use super::*;
use crate::command::InstantValue;
use crate::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE;
use crate::source::publication::{
    SourceAuthorityCommand, SourceAuthorityReceipt, SourceCell, SourceIntent, SourceOutcome,
};

fn properties() -> Vec<(String, String)> {
    vec![("owner".into(), "data".into())]
}

fn binding() -> ManagedIcebergTable {
    ManagedIcebergTable {
        ordinary: None,
        generated: None,
        column_tags: Default::default(),
        tenant: "tenant-a".into(),
        catalog: "lake".into(),
        catalog_incarnation: "inc".into(),
        catalog_revision: 1,
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [7; 16],
        location: "file:///warehouse/lake/raw/events".into(),
        metadata_location: "file:///warehouse/lake/raw/events/metadata/00001.json".into(),
        previous_metadata_location: Some(
            "file:///warehouse/lake/raw/events/metadata/00000.json".into(),
        ),
        format_version: 2,
        head_revision: 3,
    }
}

#[test]
fn managed_iceberg_table_roundtrip_keeps_only_small_pointer_fields() {
    let table = binding();
    let mut out = Vec::new();
    table.append(&mut out).unwrap();
    let mut r = Cursor::new(&out);
    assert_eq!(ManagedIcebergTable::read(&mut r).unwrap(), table);
    r.finish().unwrap();
    assert!(out.len() < 4096);
    assert_eq!(table.table_identity().catalog, "lake");
}

#[test]
fn managed_iceberg_cancel_requires_new_location_and_nonzero_uuid() {
    let mut table = ManagedIcebergTable {
        ordinary: None,
        generated: None,
        column_tags: Default::default(),
        tenant: "tenant-a".into(),
        catalog: "lake".into(),
        catalog_incarnation: "inc".into(),
        catalog_revision: 1,
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [7; 16],
        location: "/warehouse/events".into(),
        metadata_location: "/warehouse/events/metadata/a.json".into(),
        previous_metadata_location: None,
        format_version: 2,
        head_revision: 1,
    };
    assert!(table.append(&mut Vec::new()).is_ok());
    table.metadata_location = "/warehouse/events/metadata/a.json".into();
    table.previous_metadata_location = Some(table.metadata_location.clone());
    assert!(table.append(&mut Vec::new()).is_err());
    table.previous_metadata_location = None;
    table.table_uuid = [0; 16];
    assert!(table.append(&mut Vec::new()).is_err());
    let action = ManagedIcebergCatalogAction::CommitTable {
        namespace: "raw".into(),
        table: "events".into(),
        table_uuid: [7; 16],
        expected_head_revision: 1,
        expected_metadata_location: "/warehouse/events/metadata/a.json".into(),
        format_version: 2,
        next_metadata_location: "/warehouse/events/metadata/a.json".into(),
        permit: None,
    };
    assert!(action.append(&mut Vec::new()).is_err());
}

#[test]
fn managed_iceberg_source_intent_and_receipt_roundtrip() {
    let (intent, outcome) = catalog_case(1);
    let source_intent = SourceIntent::ManagedIcebergCatalog(intent);
    assert_eq!(source_intent.require_ordinary_authority(), Ok(()));
    let body = source_intent.encode_body().unwrap();
    assert_eq!(
        SourceIntent::decode_body(MANAGED_ICEBERG_INTENT_TAG, &body).unwrap(),
        source_intent
    );
    let receipt = SourceAuthorityReceipt {
        operation_id: vec![1],
        intent_sha256: [2; 32],
        applied_revision: 1,
        absolute_deadline: InstantValue {
            epoch_second: 10,
            nano: 0,
        },
        outcome: SourceOutcome::ManagedIcebergCatalog(outcome),
    };
    let raw = receipt.encode(1024).unwrap();
    assert_eq!(SourceAuthorityReceipt::decode(&raw, 1024).unwrap(), receipt);
}

#[test]
fn managed_iceberg_intent_and_outcome_roundtrip() {
    let (intent, outcome) = catalog_case(1);
    let mut raw = Vec::new();
    intent.append(&mut raw).unwrap();
    let mut r = Cursor::new(&raw);
    assert_eq!(ManagedIcebergCatalogIntent::read(&mut r).unwrap(), intent);
    r.finish().unwrap();
    assert!(raw.len() <= MAX_MANAGED_ICEBERG_COMMAND_BYTES);
    let mut raw = Vec::new();
    outcome.append(&mut raw).unwrap();
    let mut r = Cursor::new(&raw);
    assert_eq!(ManagedIcebergCatalogOutcome::read(&mut r).unwrap(), outcome);
    r.finish().unwrap();
}

#[test]
fn managed_iceberg_keys_order_namespaces_and_tables_by_exact_bytes() {
    let a = namespace_key(1, "tenant-a", "lake", "inc", "raw").unwrap();
    let b = namespace_key(1, "tenant-a", "lake", "inc", "raw2").unwrap();
    assert!(a < b);
    let t = table_key(1, "tenant-a", "lake", "inc", "raw", "events").unwrap();
    assert!(t.starts_with(&table_prefix(1, "tenant-a", "lake", "inc", "raw").unwrap()));
    assert_ne!(
        namespace_prefix(1, "tenant-a", "lake", "inc").unwrap(),
        namespace_key(1, "tenant-a", "lake", "inc", "raw").unwrap()
    );
    assert!(namespace_key(1, "tenant-a", "lake", "inc", "*").is_err());
    assert!(
        t < crate::state::prefix_upper_bound(
            &table_prefix(1, "tenant-a", "lake", "inc", "raw").unwrap()
        )
        .unwrap()
    );
}

#[test]
fn ordered_leaves_preserve_utf8_order_and_reject_non_names() {
    let ns = |name| namespace_key(1, "tenant-a", "lake", "inc", name);
    let table = |name| table_key(1, "tenant-a", "lake", "inc", "raw", name);
    let names = ["a", "a ", "aa", "z", "é", "éa", "雪", "𐀀"];
    for pair in names.windows(2) {
        assert!(ns(pair[0]).unwrap() < ns(pair[1]).unwrap());
        assert!(table(pair[0]).unwrap() < table(pair[1]).unwrap());
    }
    // A maximum-length leaf still sorts by its content, not its width.
    let max = "é".repeat(MAX_IDENTIFIER_BYTES / 2);
    assert!(ns(&max).unwrap() < ns("雪").unwrap());
    assert!(table(&max).unwrap() < table("雪").unwrap());
    let over = format!("{max}x");
    for bad in ["", " ", "*", "\0", "a\0b", "a\x1f", "a\x7f", &over] {
        assert!(ns(bad).is_err());
        assert!(table(bad).is_err());
    }
    // The namespace in a table prefix is an exact parent, not a leaf.
    let parent = table_prefix(1, "tenant-a", "lake", "inc", "a").unwrap();
    assert!(!table_key(1, "tenant-a", "lake", "inc", "aa", "e")
        .unwrap()
        .starts_with(&parent));
}

fn catalog_intent(action: ManagedIcebergCatalogAction) -> ManagedIcebergCatalogIntent {
    ManagedIcebergCatalogIntent {
        coordinator_certificate_sha256: [3; 32],
        tenant: "tenant-a".into(),
        principal: "alice".into(),
        catalog: "lake".into(),
        catalog_incarnation: "inc".into(),
        catalog_revision: 2,
        action,
    }
}

fn catalog_case(tag: u8) -> (ManagedIcebergCatalogIntent, ManagedIcebergCatalogOutcome) {
    use ManagedIcebergCatalogAction::*;
    let namespace = "raw".to_owned();
    let table = "events".to_owned();
    let table_uuid = [7; 16];
    let action = match tag {
        1 => CreateNamespace {
            permit: None,
            namespace,
            properties: properties(),
        },
        2 => AlterNamespace {
            namespace,
            expected_revision: 5,
            updates: properties(),
            removals: vec!["color".into()],
        },
        3 => DropNamespace {
            namespace,
            expected_revision: 5,
        },
        4 => CreateTable {
            permit: None,
            namespace,
            table,
            table_uuid,
            location: "s3://bucket/table".into(),
            metadata_location: "s3://bucket/v1".into(),
            format_version: 2,
        },
        5 => CommitTable {
            namespace,
            table,
            table_uuid,
            expected_head_revision: 7,
            expected_metadata_location: "s3://bucket/v1".into(),
            format_version: 3,
            next_metadata_location: "s3://bucket/v2".into(),
            permit: None,
        },
        6 => RenameTable {
            permit: None,
            namespace,
            table,
            table_uuid,
            expected_head_revision: 7,
            expected_metadata_location: "s3://bucket/v1".into(),
            new_namespace: "clean".into(),
            new_table: "clicks".into(),
        },
        7 => DropTable {
            permit: None,
            namespace,
            table,
            table_uuid,
            expected_head_revision: 7,
            expected_metadata_location: "s3://bucket/v1".into(),
        },
        _ => unreachable!(),
    };
    let outcome = ManagedIcebergCatalogOutcome {
        action: tag,
        catalog: "lake".into(),
        namespace: "raw".into(),
        table: if tag >= 4 {
            "events".into()
        } else {
            String::new()
        },
        table_uuid: if tag >= 4 { table_uuid } else { [0; 16] },
        namespace_revision: match tag {
            1 => 1,
            2 => 6,
            _ => 5,
        },
        head_revision: match tag {
            4 => 1,
            5 | 6 => 8,
            7 => 7,
            _ => 0,
        },
        metadata_location: match tag {
            4 | 6 => "s3://bucket/v1".into(),
            5 => "s3://bucket/v2".into(),
            _ => String::new(),
        },
    };
    (catalog_intent(action), outcome)
}

fn digest(intent: SourceIntent) -> [u8; 32] {
    SourceAuthorityCommand::intent_digest(
        SECURITY_SOURCE_PUBLICATION_SCOPE,
        b"catalog-operation",
        InstantValue {
            epoch_second: 15,
            nano: 0,
        },
        &intent,
    )
    .unwrap()
}

#[test]
fn unicode_namespace_matches_java_intent_digest() {
    let action = ManagedIcebergCatalogAction::CreateNamespace {
        permit: None,
        namespace: "雪🌱".into(),
        properties: vec![("owner".into(), "数据".into())],
    };
    let intent = SourceIntent::ManagedIcebergCatalog(catalog_intent(action));
    assert_eq!(
        meta_common::hex::encode_lower(&digest(intent)),
        "ec41a7311a16756ea17fcf077fabcbfc116aec67f7cba211116a52c69e5fde5e"
    );
}

#[test]
fn catalog_commands_and_receipts_bind_original_uuid() {
    use sha2::{Digest, Sha256};
    let mut bytes = Sha256::new();
    for tag in 1..=7 {
        let (intent, outcome) = catalog_case(tag);
        let original = SourceIntent::ManagedIcebergCatalog(intent);
        let encoded = original.encode_body().unwrap();
        let replay = SourceIntent::decode_body(MANAGED_ICEBERG_INTENT_TAG, &encoded).unwrap();
        assert_eq!(replay, original);
        bytes.update(encoded);
        let receipt = SourceAuthorityReceipt {
            operation_id: b"catalog-operation".to_vec(),
            intent_sha256: digest(original),
            applied_revision: 21,
            absolute_deadline: InstantValue {
                epoch_second: 15,
                nano: 0,
            },
            outcome: SourceOutcome::ManagedIcebergCatalog(outcome),
        };
        let archived = receipt.encode(1024).unwrap();
        assert_eq!(
            SourceAuthorityReceipt::decode(&archived, 1024).unwrap(),
            receipt
        );
        replay.require_outcome(&receipt.outcome).unwrap();
        bytes.update(archived);
    }
    // All seven requests and persisted receipts, including the UUID for RENAME and DROP.
    assert_eq!(
        format!("{:x}", bytes.finalize()),
        "c48de1f7339fecfc8d2aeb2c12414589462240a1b5ccd51c531e7676439d1f66"
    );
}

#[test]
fn original_receipt_must_match_the_action_revision_and_target() {
    for tag in 1..=7 {
        let (intent, mut outcome) = catalog_case(tag);
        assert!(intent.matches_outcome(&outcome));
        let mut forged = outcome.clone();
        if tag <= 3 {
            forged.namespace_revision += 1;
        } else {
            forged.head_revision += 1;
        }
        assert!(
            SourceIntent::ManagedIcebergCatalog(intent.clone())
                .require_outcome(&SourceOutcome::ManagedIcebergCatalog(forged))
                .is_err(),
            "tag {tag} accepted another revision"
        );
        outcome.namespace = "other".into();
        assert!(!intent.matches_outcome(&outcome));
    }
    let (intent, mut receipt) = catalog_case(5);
    receipt.table_uuid = [9; 16];
    assert!(!intent.matches_outcome(&receipt));
    receipt.table_uuid = [7; 16];
    receipt.metadata_location = "s3://bucket/v1".into();
    assert!(!intent.matches_outcome(&receipt));
}

#[test]
fn rename_receipt_binds_source_and_original_digest_binds_destination() {
    let (mut original, mut receipt) = catalog_case(6);
    let before = digest(SourceIntent::ManagedIcebergCatalog(original.clone()));
    assert!(original.matches_outcome(&receipt));
    receipt.namespace = "clean".into();
    receipt.table = "clicks".into();
    assert!(!original.matches_outcome(&receipt));
    let mut other_namespace = original.clone();
    let ManagedIcebergCatalogAction::RenameTable { new_namespace, .. } =
        &mut other_namespace.action
    else {
        unreachable!()
    };
    *new_namespace = "different".into();
    assert_ne!(
        digest(SourceIntent::ManagedIcebergCatalog(other_namespace)),
        before
    );
    let ManagedIcebergCatalogAction::RenameTable { new_table, .. } = &mut original.action else {
        unreachable!()
    };
    *new_table = "late".into();
    assert_ne!(
        digest(SourceIntent::ManagedIcebergCatalog(original)),
        before
    );
}

#[test]
fn catalog_revision_never_wraps_or_exceeds_signed_long_range() {
    let max = i64::MAX as u64;
    let mut view = ManagedIcebergCatalogRead {
        retained_original: None,
        catalog: "lake".into(),
        catalog_incarnation: "inc".into(),
        catalog_revision: max,
        present: false,
        paimon_schema: None,
        visible_names: None,
        namespaces: Vec::new(),
        tables: Vec::new(),
    };
    view.require_bounds().unwrap();
    view.catalog_revision = max + 1;
    assert!(view.require_bounds().is_err());
    for (expected, actual, matches) in [
        (0, 1, false),
        (max - 1, max, true),
        (max, max + 1, false),
        (u64::MAX, 0, false),
        (u64::MAX, 1, false),
    ] {
        let (mut intent, mut outcome) = catalog_case(5);
        let ManagedIcebergCatalogAction::CommitTable {
            expected_head_revision,
            ..
        } = &mut intent.action
        else {
            unreachable!()
        };
        *expected_head_revision = expected;
        outcome.head_revision = actual;
        assert_eq!(intent.matches_outcome(&outcome), matches);
        assert_eq!(
            intent.append(&mut Vec::new()).is_ok(),
            (1..=max).contains(&expected)
        );
        assert_eq!(
            outcome.append(&mut Vec::new()).is_ok(),
            (1..=max).contains(&actual)
        );
    }
}

#[test]
fn namespace_budgets_apply_to_utf8_content_and_canonical_sets() {
    for bad in ["key\0", "line\nbreak", "foo\u{7f}"] {
        assert!(require_property_budget(&[(bad.into(), "v".into())]).is_err());
        assert!(require_property_budget(&[("k".into(), bad.into())]).is_err());
    }
    let mut record = ManagedIcebergNamespace {
        tenant: "tenant-a".into(),
        catalog: "lake".into(),
        catalog_incarnation: "inc".into(),
        catalog_revision: 1,
        namespace: "ø".repeat(128),
        properties: (0..16)
            .map(|i| (format!("{i:02}"), "x".repeat(1022)))
            .collect(),
        revision: 1,
    };
    let mut bytes = Vec::new();
    record.append(&mut bytes).unwrap();
    assert_eq!(
        ManagedIcebergNamespace::read(&mut Cursor::new(&bytes)).unwrap(),
        record
    );
    let create = |record: &ManagedIcebergNamespace| ManagedIcebergCatalogAction::CreateNamespace {
        permit: None,
        namespace: record.namespace.clone(),
        properties: record.properties.clone(),
    };
    let mut canonical = Vec::new();
    create(&record).append(&mut canonical).unwrap();
    record.properties.reverse();
    assert!(record.append(&mut Vec::new()).is_err());
    let mut sorted = Vec::new();
    create(&record).append(&mut sorted).unwrap();
    assert_eq!(sorted, canonical);
    record.properties.reverse();
    record.properties[0].1.push('x');
    assert!(record.append(&mut Vec::new()).is_err());
    assert!(create(&record).append(&mut Vec::new()).is_err());
    record.properties.truncate(1);
    record.properties[0].1 = "x".repeat(MAX_PROPERTY_BYTES);
    assert!(record.append(&mut Vec::new()).is_ok());
    record.properties[0].1.push('x');
    assert!(record.append(&mut Vec::new()).is_err());
    record.properties = Vec::new();
    record.namespace.push('x');
    assert!(record.append(&mut Vec::new()).is_err());
    assert!(namespace_key(1, "tenant-a", "lake", "inc", &record.namespace).is_err());
}

#[test]
fn namespace_removal_limit_is_identical_for_encode_and_decode() {
    let action = |count: usize| ManagedIcebergCatalogAction::AlterNamespace {
        namespace: "raw".into(),
        expected_revision: 1,
        updates: Vec::new(),
        removals: (0..count).map(|n| format!("key-{n:03}")).collect(),
    };
    let mut bytes = Vec::new();
    action(MAX_PROPERTIES).append(&mut bytes).unwrap();
    assert_eq!(
        ManagedIcebergCatalogAction::read(&mut Cursor::new(&bytes)).unwrap(),
        action(MAX_PROPERTIES)
    );
    let over = action(MAX_PROPERTIES + 1);
    assert!(over.append(&mut Vec::new()).is_err());
    // tag, framed namespace, revision and empty updates precede the count.
    let offset = 1 + 2 + 3 + 8 + 2;
    bytes[offset..offset + 2].copy_from_slice(&129u16.to_be_bytes());
    assert!(matches!(
        ManagedIcebergCatalogAction::read(&mut Cursor::new(&bytes)),
        Err(CodecError::Bounds)
    ));
}

#[test]
fn stored_bindings_use_ordered_incarnation_keys_and_canonical_cell_bytes() {
    use crate::source::publication::validate_source_relative_record;
    use sha2::{Digest, Sha256};
    let mut bytes = Sha256::new();
    let namespace = ManagedIcebergNamespace {
        tenant: "tenant-a".into(),
        catalog: "lake".into(),
        catalog_incarnation: "inc".into(),
        catalog_revision: 1,
        namespace: "raw".into(),
        properties: properties(),
        revision: 5,
    };
    for (record, prefix, name) in [
        (
            SourceCell::ManagedIcebergNamespace(Box::new(namespace)),
            namespace_prefix(12, "tenant-a", "lake", "inc").unwrap(),
            "raw",
        ),
        (
            SourceCell::ManagedIcebergTable(Box::new(binding())),
            table_prefix(12, "tenant-a", "lake", "inc", "raw").unwrap(),
            "events",
        ),
    ] {
        let key = record.key(12).unwrap();
        let value = record.encode(19).unwrap();
        assert_eq!(key, [prefix.as_slice(), name.as_bytes(), &[0, 2]].concat());
        let relative = &key[9..];
        let checked = validate_source_relative_record(false, relative, &value).unwrap();
        assert_eq!(checked.revision, 19);
        let mut wrong_version = relative.to_vec();
        *wrong_version.last_mut().unwrap() = 3;
        assert!(validate_source_relative_record(false, &wrong_version, &value).is_err());
        let (revision, restored) = SourceCell::decode(&value).unwrap();
        assert_eq!(revision, 19);
        assert_eq!(restored, record);
        assert_eq!(restored.key(12).unwrap(), key);

        // Pin the digest over the deliberately rejected framed keys and the
        // current encoded values. The two layouts must never be admitted
        // together or change source budget accounting.
        let mut previous = prefix;
        crate::command::framed(&mut previous, name.as_bytes()).unwrap();
        assert_eq!(previous.len(), key.len());
        assert!(validate_source_relative_record(false, &previous[9..], &value).is_err());
        bytes.update(previous);
        bytes.update(value);
    }
    assert_eq!(
        format!("{:x}", bytes.finalize()),
        "474ba14906246ea1dc443cf37d4dcc251a6ea6c43a879e876bbe5920f9d5798d"
    );
}

#[test]
fn native_table_versions_agree_for_cells_and_mutations() {
    let mut table = binding();
    let mut cell = Vec::new();
    table.append(&mut cell).unwrap();
    let version_offset = cell.len() - 1 - size_of::<u64>();
    for version in [0, 1, 2, 3, 4, u8::MAX] {
        let supported = (1..=3).contains(&version);
        table.format_version = version;
        assert_eq!(table.append(&mut Vec::new()).is_ok(), supported);
        cell[version_offset] = version;
        assert_eq!(
            ManagedIcebergTable::read(&mut Cursor::new(&cell)).is_ok(),
            supported
        );
        for tag in [4, 5] {
            let mut action = catalog_case(tag).0.action;
            match &mut action {
                ManagedIcebergCatalogAction::CreateTable { format_version, .. }
                | ManagedIcebergCatalogAction::CommitTable { format_version, .. } => {
                    *format_version = version
                }
                _ => unreachable!(),
            }
            assert_eq!(action.append(&mut Vec::new()).is_ok(), supported);
        }
    }
}

#[test]
fn exclusive_roots_collapse_aliases_and_retirement_drops_name_but_keeps_both_keys() {
    let mut table = binding();
    let live = table.identity();
    let retired = table.retained().unwrap();
    assert_eq!(live.uuid_key(7), retired.uuid_key(7));
    assert_eq!(live.root_key(7), retired.root_key(7));
    assert_ne!(live, retired);
    for identity in [live, retired] {
        for index in [
            SourceCell::IcebergUuid(Box::new(identity.clone())),
            SourceCell::IcebergRoot(Box::new(identity.clone())),
        ] {
            assert_eq!(
                SourceCell::decode(&index.encode(11).unwrap()).unwrap(),
                (11, index)
            );
        }
    }
    assert_eq!(
        table_root_key(7, "file:///warehouse/table/").unwrap(),
        table_root_key(7, "/warehouse/table").unwrap()
    );
    assert_eq!(
        table_root_key(7, "file:/warehouse/table").unwrap(),
        table_root_key(7, "/warehouse/table").unwrap()
    );
    assert_eq!(
        table_root_key(7, "s3a://Bucket/warehouse/table/").unwrap(),
        table_root_key(7, "s3://bucket/warehouse/table").unwrap()
    );
    assert_ne!(
        table_root_key(7, "s3://bucket/Table").unwrap(),
        table_root_key(7, "s3://bucket/table").unwrap()
    );
    for bad in [
        "",
        "/",
        "file://bucket/path",
        "s3://bucket",
        "/a//b",
        "/a/../b",
        "/a/./b",
        "s3://bucket/a%20b",
        "s3://bucket/a?x",
    ] {
        table.location = bad.into();
        assert!(table.validate().is_err(), "{bad}");
    }
}

#[test]
fn rename_and_drop_commit_the_expected_uuid_in_intent_and_receipt() {
    for tag in [6, 7] {
        let (intent, mut receipt) = catalog_case(tag);
        let original = digest(SourceIntent::ManagedIcebergCatalog(intent.clone()));
        receipt.table_uuid = [9; 16];
        assert!(!intent.matches_outcome(&receipt));
        let mut changed = intent;
        match &mut changed.action {
            ManagedIcebergCatalogAction::RenameTable { table_uuid, .. }
            | ManagedIcebergCatalogAction::DropTable { table_uuid, .. } => {
                *table_uuid = receipt.table_uuid
            }
            _ => unreachable!(),
        }
        assert!(changed.matches_outcome(&receipt));
        assert_ne!(
            original,
            digest(SourceIntent::ManagedIcebergCatalog(changed))
        );
    }
}

#[test]
fn visible_names_are_canonical_and_cannot_be_mixed_with_catalog_records() {
    let mut view = ManagedIcebergCatalogRead {
        retained_original: None,
        catalog: "lake".into(),
        catalog_incarnation: "inc".into(),
        catalog_revision: 2,
        present: true,
        paimon_schema: None,
        visible_names: Some(VisibleNames {
            namespace: None,
            authorization_revision: 3,
            names: vec!["a".into(), "aa".into(), "雪".into()],
        }),
        namespaces: vec![],
        tables: vec![],
    };
    view.require_bounds().unwrap();
    view.tables.push(binding());
    assert!(view.require_bounds().is_err());
    view.tables.clear();
    for names in [
        vec!["aa".into(), "a".into()],
        vec!["a".into(), "a".into()],
        vec![VisibleNames::RESERVED.into()],
        vec!["*".into()],
        (0..=MAX_LIST_RECORDS).map(|i| format!("s{i:04}")).collect(),
    ] {
        view.visible_names.as_mut().unwrap().names = names;
        assert!(view.require_bounds().is_err());
    }
    let projection = view.visible_names.as_mut().unwrap();
    projection.names.pop();
    view.require_bounds().unwrap();
    view.visible_names.as_mut().unwrap().names.clear();
    view.require_bounds().unwrap();
    view.visible_names.as_mut().unwrap().authorization_revision = 0;
    assert!(view.require_bounds().is_err());
}

#[test]
fn table_names_require_a_public_parent_and_exclude_both_internal_prefixes() {
    let mut view = VisibleNames {
        namespace: Some("sales".into()),
        authorization_revision: 2,
        names: vec!["orders".into()],
    };
    view.validate().unwrap();
    for name in ["__PANGROVA_MAT_42", "__pg_dt_01", "__Pg_Dt_", ""] {
        view.names[0] = name.into();
        assert!(view.validate().is_err());
    }
    view.names.clear();
    view.namespace = Some(VisibleNames::RESERVED.into());
    assert!(view.validate().is_err());
}

#[test]
fn guarded_commit_carries_a_single_unambiguous_target_and_proof() {
    use crate::source::{publication::DdlExecutionOwner, quality::WriteQualityProof};
    let (mut intent, outcome) = catalog_case(5);
    let evidence = IcebergWritePermit {
        generated: None,
        stream: None,
        native_preparation_sha256: None,
        owner: DdlExecutionOwner {
            execution_id: "run".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "process".into(),
            fence: 3,
            coordinator_certificate_sha256: [3; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [4; 32],
        authorization_revision: 5,
        commit_fingerprint: [6; 32],
        rule_revision: 8,
        proof: Some(WriteQualityProof {
            event_sha256: [9; 32],
            applied_revision: 10,
            content_sha256: [11; 32],
            source_sha256: [12; 32],
        }),
    };
    let query = evidence.selection(&intent).unwrap();
    assert_eq!(query.scope.target.table_uuid, [7; 16]);
    assert_eq!(query.expected_head_revision, 7);
    let mut wrong = intent.clone();
    wrong.coordinator_certificate_sha256 = [4; 32];
    assert!(evidence.selection(&wrong).is_err());
    let ManagedIcebergCatalogAction::CommitTable { permit, .. } = &mut intent.action else {
        unreachable!()
    };
    *permit = Some(Box::new(evidence.clone()));
    let mut generated = intent.clone();
    let ManagedIcebergCatalogAction::CommitTable {
        expected_metadata_location,
        next_metadata_location,
        format_version,
        permit: Some(e),
        ..
    } = &mut generated.action
    else {
        unreachable!()
    };
    *expected_metadata_location = "s3://bucket/table/metadata/v1".into();
    *next_metadata_location = "s3://bucket/table/metadata/v2".into();
    *format_version = 2;
    e.generated = Some(Box::new(GeneratedAppend {
        parent: [20; 32],
        policy: [21; 32],
        head: GeneratedColumns {
            declaration: [8; 32],
            models: vec![PinnedModelRevision {
                name: "vec".into(),
                incarnation: [6; 16],
                version: 4,
                dimension: 384,
                digest: [9; 32],
            }],
            metadata: crate::object::ImmutableObjectRef {
                provider: crate::object::ObjectProvider::S3,
                scope_sha256: [18; 32],
                object_key: "table/metadata/v2".into(),
                version_id: "version-2".into(),
                size_bytes: 97,
                content_sha256: [19; 32],
            },
            snapshot: Some((7, 1)),
        },
    }));
    let write = SourceIntent::ManagedIcebergCatalog(generated);
    let mut raw = write.encode_body().unwrap();
    assert_eq!(
        SourceIntent::decode_body(write.discriminator(), &raw).unwrap(),
        write
    );
    raw.pop();
    assert!(SourceIntent::decode_body(write.discriminator(), &raw).is_err());
    assert_eq!(
        meta_common::hex::encode_lower(&digest(write)),
        "bf2e9bd73d077393fbfe4b2d986ab2a01888c1fc15deb3eaecf9d1f3c25625bd"
    );
    assert!(intent.matches_outcome(&outcome));
    let request = SourceIntent::ManagedIcebergCatalog(intent);
    let mut bytes = request.encode_body().unwrap();
    let tag = request.discriminator();
    assert_eq!(SourceIntent::decode_body(tag, &bytes).unwrap(), request);
    bytes.pop();
    assert!(SourceIntent::decode_body(tag, &bytes).is_err());
    assert_eq!(
        meta_common::hex::encode_lower(&digest(request)),
        "ee097d9be212519f9ee986c164ae52670f4c38724aa35c70ddae70c24f70e5f2"
    );
}

#[test]
fn iceberg_column_tags_follow_uuid_and_field_across_replay_and_clear() {
    let mut table = binding();
    let change = ColumnTagChange {
        authorization_revision: 4,
        expected_tag_revision: 0,
        field_id: 3,
        column: "email".into(),
        key: "pii_type".into(),
        value: Some("PII_EMAIL".into()),
    };
    let action = ManagedIcebergCatalogAction::ColumnTag {
        namespace: table.namespace.clone(),
        table: table.table.clone(),
        table_uuid: table.table_uuid,
        expected_head_revision: table.head_revision,
        expected_metadata_location: table.metadata_location.clone(),
        change: change.clone(),
    };
    let intent = SourceIntent::ManagedIcebergCatalog(catalog_intent(action));
    let body = intent.encode_body().unwrap();
    assert_eq!(
        SourceIntent::decode_body(MANAGED_ICEBERG_INTENT_TAG, &body).unwrap(),
        intent
    );
    assert_eq!(
        meta_common::hex::encode_lower(&digest(intent)),
        "32965a7d745bad41238b74f0a86f09ea1382f0358088c77db90f0c10ef99099f"
    );
    assert!(table
        .column_tags
        .changed(&ColumnTagChange {
            value: Some("custom".into()),
            ..change.clone()
        })
        .is_none());
    table.column_tags = table.column_tags.changed(&change).unwrap();
    assert!(table.column_tags.requires_mask());
    assert!(table.column_tags.changed(&change).is_none());
    table.table = "renamed".into();
    let mut bytes = Vec::new();
    table.append(&mut bytes).unwrap();
    assert_eq!(
        ManagedIcebergTable::read(&mut Cursor::new(&bytes)).unwrap(),
        table
    );
    assert!(ManagedIcebergTable::read(&mut Cursor::new(&bytes[..bytes.len() - 1])).is_err());
    table.column_tags = table
        .column_tags
        .changed(&ColumnTagChange {
            expected_tag_revision: 1,
            value: None,
            ..change.clone()
        })
        .unwrap();
    assert!(!table.column_tags.requires_mask());
    assert!(table.column_tags.changed(&change).is_none());
    bytes.clear();
    table.append(&mut bytes).unwrap();
    assert_eq!(
        ManagedIcebergTable::read(&mut Cursor::new(&bytes)).unwrap(),
        table
    );
    assert!(binding().column_tags.bindings.is_empty());
}

#[test]
fn original_iceberg_create_binds_the_statement_and_the_exact_sdk_pointer() {
    use crate::source::publication::DdlExecutionOwner;
    let (mut intent, outcome) = catalog_case(4);
    assert!(intent.ddl_statement_sha256().is_err());
    let ManagedIcebergCatalogAction::CreateTable { permit, .. } = &mut intent.action else {
        unreachable!()
    };
    *permit = Some(Box::new(IcebergDdlPermit {
        ordinary: None,
        generated: None,
        owner: DdlExecutionOwner {
            execution_id: "run".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "process".into(),
            fence: 3,
            coordinator_certificate_sha256: [3; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [4; 32],
        authorization_revision: 5,
    }));
    let expected = intent.ddl_statement_sha256().unwrap();
    assert!(intent.matches_outcome(&outcome));
    let request = SourceIntent::ManagedIcebergCatalog(intent.clone());
    let mut bytes = request.encode_body().unwrap();
    assert_eq!(
        SourceIntent::decode_body(request.discriminator(), &bytes).unwrap(),
        request
    );
    bytes.pop();
    assert!(SourceIntent::decode_body(request.discriminator(), &bytes).is_err());
    let ManagedIcebergCatalogAction::CreateTable {
        metadata_location, ..
    } = &mut intent.action
    else {
        unreachable!()
    };
    metadata_location.push('x');
    assert_ne!(intent.ddl_statement_sha256().unwrap(), expected);
    intent.coordinator_certificate_sha256 = [4; 32];
    assert!(intent.ddl_statement_sha256().is_err());
    assert_eq!(
        meta_common::hex::encode_lower(&expected),
        "cfe48ef47d587a1d828e63ca8ff932e1dc8dbfe30805901d363f5b055c98f395"
    );
}

#[test]
fn generated_create_binds_the_declaration_model_incarnation_and_revision() {
    use crate::source::publication::DdlExecutionOwner;
    let (mut intent, mut outcome) = catalog_case(4);
    let ManagedIcebergCatalogAction::CreateTable {
        permit,
        metadata_location,
        ..
    } = &mut intent.action
    else {
        unreachable!()
    };
    outcome.metadata_location = "s3://bucket/table/metadata/v1".into();
    *metadata_location = outcome.metadata_location.clone();
    *permit = Some(Box::new(IcebergDdlPermit {
        ordinary: None,
        generated: Some(Box::new(GeneratedColumns {
            metadata: crate::object::ImmutableObjectRef {
                provider: crate::object::ObjectProvider::S3,
                scope_sha256: [18; 32],
                object_key: "table/metadata/v1".into(),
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
        })),
        owner: DdlExecutionOwner {
            execution_id: "run".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "process".into(),
            fence: 3,
            coordinator_certificate_sha256: [3; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [4; 32],
        authorization_revision: 5,
    }));
    let original = intent.ddl_statement_sha256().unwrap();
    assert_eq!(
        meta_common::hex::encode_lower(&original),
        "b9e5318847105b7549808170773f20066b240b622385d358584361662bc4d160"
    );
    assert!(intent.matches_outcome(&outcome));
    let request = SourceIntent::ManagedIcebergCatalog(intent.clone());
    let mut bytes = request.encode_body().unwrap();
    assert_eq!(
        SourceIntent::decode_body(request.discriminator(), &bytes).unwrap(),
        request
    );
    bytes.pop();
    assert!(SourceIntent::decode_body(request.discriminator(), &bytes).is_err());
    let change = |intent: &mut ManagedIcebergCatalogIntent, f: fn(&mut GeneratedColumns)| {
        let ManagedIcebergCatalogAction::CreateTable {
            permit: Some(p), ..
        } = &mut intent.action
        else {
            unreachable!()
        };
        f(p.generated.as_mut().unwrap());
    };
    let mut altered = intent.clone();
    change(&mut altered, |g| g.metadata.version_id = "version-2".into());
    assert_ne!(altered.ddl_statement_sha256().unwrap(), original);
    change(&mut altered, |g| g.snapshot = Some((1, 1)));
    assert!(altered.ddl_statement_sha256().is_err());
    change(&mut intent, |g| g.models[0].incarnation = [5; 16]);
    assert_ne!(intent.ddl_statement_sha256().unwrap(), original);
    change(&mut intent, |g| g.models.push(g.models[0].clone()));
    assert!(intent.ddl_statement_sha256().is_err());
}

#[test]
fn original_lifecycle_requires_exact_owner_and_head_and_preserves_receipt_kind() {
    use crate::source::publication::DdlExecutionOwner;
    for (tag, expected) in [
        (
            1,
            "d860d184db598fd6dacdb0f4948cd0c68bde348110a72a98afcb5cec54bf3417",
        ),
        (
            6,
            "5b79fde67ed74d142dded87a985ed615c685d55829c55900b920b0f02b72e49e",
        ),
        (
            7,
            "244bb6bb6475ef89d75eda450a7a284ba7b164db2180103abe5a17562371a2c6",
        ),
    ] {
        let (mut intent, outcome) = catalog_case(tag);
        assert!(intent.ddl_statement_sha256().is_err());
        let permit = match &mut intent.action {
            ManagedIcebergCatalogAction::CreateNamespace { permit, .. }
            | ManagedIcebergCatalogAction::RenameTable { permit, .. }
            | ManagedIcebergCatalogAction::DropTable { permit, .. } => permit,
            _ => unreachable!(),
        };
        *permit = Some(Box::new(IcebergDdlPermit {
            ordinary: None,
            generated: None,
            owner: DdlExecutionOwner {
                execution_id: "run".into(),
                owner_id: "coordinator".into(),
                owner_incarnation: "process".into(),
                fence: 3,
                coordinator_certificate_sha256: [3; 32],
                coordinator_enrollment_revision: 1,
            },
            acceptance_sha256: [4; 32],
            authorization_revision: 5,
        }));

        let signed = intent.ddl_statement_sha256().unwrap();
        assert_eq!(
            signed
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
            expected
        );
        assert!(intent.matches_outcome(&outcome));
        let request = SourceIntent::ManagedIcebergCatalog(intent.clone());
        let wire = request.encode_body().unwrap();
        assert_eq!(
            SourceIntent::decode_body(request.discriminator(), &wire).unwrap(),
            request
        );
        assert!(
            SourceIntent::decode_body(request.discriminator(), &wire[..wire.len() - 1]).is_err()
        );
        match &mut intent.action {
            ManagedIcebergCatalogAction::CreateNamespace { properties, .. } => {
                properties[0].1 = "changed".into()
            }
            ManagedIcebergCatalogAction::RenameTable { new_table, .. } => {
                *new_table = "other".into()
            }
            ManagedIcebergCatalogAction::DropTable {
                expected_head_revision,
                ..
            } => *expected_head_revision += 1,
            _ => unreachable!(),
        }
        assert_ne!(intent.ddl_statement_sha256().unwrap(), signed);
        intent.coordinator_certificate_sha256 = [8; 32];
        assert!(intent.ddl_statement_sha256().is_err());
    }
}

#[test]
fn ordinary_empty_creation_carries_one_exact_sdk_origin_not_a_snapshot_or_generated_head() {
    use crate::{
        object::{ImmutableObjectRef, ObjectProvider},
        source::publication::DdlExecutionOwner,
    };
    let (mut intent, _) = catalog_case(4);
    let ManagedIcebergCatalogAction::CreateTable {
        permit,
        location,
        metadata_location,
        ..
    } = &mut intent.action
    else {
        unreachable!()
    };
    *location = "oss://bucket/table".into();
    *metadata_location = "oss://bucket/table/metadata/v1".into();
    let initial = OrdinaryInitial {
        metadata: ImmutableObjectRef {
            provider: ObjectProvider::Oss,
            scope_sha256: [0x12; 32],
            object_key: "table/metadata/v1".into(),
            version_id: "version-1".into(),
            size_bytes: 79,
            content_sha256: [0x13; 32],
        },
        fields: [(1, "id".into()), (2, "data".into())].into(),
    };
    *permit = Some(Box::new(IcebergDdlPermit {
        ordinary: Some(Box::new(initial.clone())),
        generated: None,
        owner: DdlExecutionOwner {
            execution_id: "run".into(),
            owner_id: "coordinator".into(),
            owner_incarnation: "process".into(),
            fence: 3,
            coordinator_certificate_sha256: [3; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [4; 32],
        authorization_revision: 5,
    }));
    let stmt = intent.ddl_statement_sha256().unwrap();
    let mut prepared = intent.clone();
    let ManagedIcebergCatalogAction::CreateTable {
        permit: Some(p), ..
    } = &mut prepared.action
    else {
        unreachable!()
    };
    p.ordinary = None;
    use crate::{
        object::{
            transfer::{
                OriginalAction, OriginalProof, OriginalTransferCuts, OriginalTransferPhase,
            },
            ImmutableObjectTarget,
        },
        source::input::FrameTransferPhase,
        storage::PersistedLogId,
    };
    let exact = &initial.metadata;
    let seed = OrdinaryCreateSeed {
        fields_sha256: OrdinaryInitial::fields_sha256(&initial.fields).unwrap(),
        prepared,
        target: ImmutableObjectTarget {
            provider: exact.provider,
            scope_sha256: exact.scope_sha256,
            object_key: exact.object_key.clone(),
            size_bytes: exact.size_bytes,
            content_sha256: exact.content_sha256,
        },
    };
    let cut = |index| PersistedLogId {
        term: 1,
        node_id: 1,
        index,
    };
    let mut slot = OrdinarySeedSlot {
        seed,
        reserved: cut(30),
        phase: FrameTransferPhase::Reserved,
        cuts: OriginalTransferCuts::new(OriginalTransferPhase::Reserved, None, None, None).unwrap(),
    };
    let keys = slot.seed.slots(1).unwrap();
    assert_ne!(keys.name, keys.uuid);
    let mut alias = slot.seed.clone();
    alias.prepared.catalog = "other".into();
    let alias_keys = alias.slots(1).unwrap();
    assert_ne!(keys.name, alias_keys.name);
    assert_eq!(keys.uuid, alias_keys.uuid);
    assert_eq!(keys.root, alias_keys.root);
    let seed_operation = slot.seed.statement_sha256().unwrap();
    assert_eq!(seed_operation, stmt);
    let proof = OriginalProof {
        start_sha256: seed_operation,
        revision: exact.clone(),
    };
    assert!(slot.verified(&intent).unwrap().is_none());
    slot.advance(&OriginalAction::Start, seed_operation, cut(31))
        .unwrap();
    assert!(slot
        .advance(&OriginalAction::Start, [7; 32], cut(32))
        .is_err());
    assert!(slot
        .advance(&OriginalAction::Verify(proof.clone()), [2; 32], cut(32))
        .is_err());
    slot.advance(&OriginalAction::Ack(proof.clone()), [2; 32], cut(32))
        .unwrap();
    assert!(slot.verified(&intent).unwrap().is_none());
    let mut wrong = proof.clone();
    wrong.revision.version_id = "sibling".into();
    assert!(slot
        .advance(&OriginalAction::Verify(wrong), [3; 32], cut(33))
        .is_err());
    slot.advance(&OriginalAction::Verify(proof), [3; 32], cut(33))
        .unwrap();
    assert_eq!(slot.verified(&intent).unwrap(), Some(exact));
    let mut changed=intent.clone();
    let ManagedIcebergCatalogAction::CreateTable{permit:Some(p),..}=&mut changed.action else{unreachable!()};
    p.ordinary.as_mut().unwrap().fields.insert(1,"sibling".into());
    assert_ne!(changed.ddl_statement_sha256().unwrap(),stmt);
    assert!(slot.verified(&changed).unwrap().is_none());
    let mut persist = Vec::new();
    slot.append(&mut persist, 33).unwrap();
    let mut cursor = Cursor::new(&persist);
    assert_eq!(OrdinarySeedSlot::read(&mut cursor).unwrap(), slot);
    cursor.finish().unwrap();
    let req = SourceIntent::ManagedIcebergCatalog(intent);
    let body = req.encode_body().unwrap();
    assert_eq!(
        SourceIntent::decode_body(req.discriminator(), &body).unwrap(),
        req
    );
    let mut table = binding();
    table.location = "oss://bucket/table".into();
    table.metadata_location = "oss://bucket/table/metadata/v1".into();
    table.previous_metadata_location = None;
    table.ordinary = Some(Box::new(initial));
    let mut wire = Vec::new();
    table.append(&mut wire).unwrap();
    assert_eq!(
        ManagedIcebergTable::read(&mut Cursor::new(&wire)).unwrap(),
        table
    );
    assert!(table.generated.is_none());
    assert!(IcebergSnapshot::generated_write(&table, stmt).is_err());
    table.previous_metadata_location = Some("oss://bucket/table/metadata/previous".into());
    assert!(table.append(&mut Vec::new()).is_err());
    table.previous_metadata_location = None;
    table.location = "oss://sibling/table".into();
    assert!(table.append(&mut Vec::new()).is_err());
}
