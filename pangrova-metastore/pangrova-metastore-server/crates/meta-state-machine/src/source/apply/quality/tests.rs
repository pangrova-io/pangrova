// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{quality::VerifiedTableRoot, tests::source_test_db};
use meta_protocol::{
    command::InstantValue,
    source::publication::DdlExecutionOwner,
    storage::{PersistedMembership, PersistedStoredMembership},
};
use meta_storage::CommitOutcome;

fn intent(principal: &str) -> QualityIntent {
    QualityIntent {
        owner: DdlExecutionOwner {
            execution_id: "create".into(),
            owner_id: "coord".into(),
            owner_incarnation: "live".into(),
            fence: 1,
            coordinator_certificate_sha256: [8; 32],
            coordinator_enrollment_revision: 1,
        },
        acceptance_sha256: [2; 32],
        principal: principal.into(),
        authorization_revision: 1,
        target: QualityTarget {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "live".into(),
            schema: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
        },
        mutation: QualityMutation::Create(QualityDefinition {
            name: "positive".into(),
            expression: "id>0".into(),
            severity: QualitySeverity::Error,
            message: None,
            schedule: None,
        }),
    }
}

fn cut<'a, 'b>(
    pinned: &'a meta_storage::ReadView<'b>,
    at: u64,
    records: usize,
) -> Selected<'a, 'b> {
    Selected::at_prior(
        pinned,
        2,
        PersistedLogId {
            term: 1,
            node_id: 1,
            index: at - 1,
        },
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
    )
}

fn stage(selected: &Selected<'_, '_>, changes: Vec<Change>, batch: &mut AtomicBatch) {
    selected.compare(batch).unwrap();
    for change in changes {
        match change {
            Change::Put(k, v) => batch.put(Family::State, &k, &v).unwrap(),
            Change::Delete(k) => batch.delete(Family::State, &k).unwrap(),
        }
    }
}

#[test]
fn concurrent_names_are_unique_per_tenant_and_stale_drop_cannot_delete_a_replacement() {
    let (root, db, limits) = source_test_db("quality-create-drop");
    let now = InstantValue {
        epoch_second: 4,
        nano: 0,
    };
    let binding = VerifiedTableRoot {
        lance: None,
        paimon: None,
        catalog_revision: 1,
        root_sha256: [6; 32],
    };
    let propose = |request: &QualityIntent, at, records| {
        let pinned = db.read_view().unwrap();
        let mut selected = cut(&pinned, at, records);
        let (changes, outcome) = plan(&mut selected, request, &binding, at, now)?;
        assert!(!selected.exhausted);
        assert_eq!(outcome.action, request.number());
        let mut batch = AtomicBatch::new(limits);
        stage(&selected, changes, &mut batch);
        Ok::<_, PlanError>(batch)
    };
    let original = intent("alex");
    let peer = intent("sam");
    assert!(propose(&original, 3, 2).is_err());
    let first = propose(&original, 3, 64).ok().unwrap();
    let concurrent = propose(&peer, 4, 64).ok().unwrap();
    assert_eq!(db.commit(first).unwrap(), CommitOutcome::Applied);
    assert_eq!(db.commit(concurrent).unwrap(), CommitOutcome::CompareFailed);
    let conflict = |request: &QualityIntent, at| {
        matches!(
            propose(request, at, 64),
            Err(PlanError::Rejected(SourceAuthorityRejection::Conflict))
        )
    };
    assert!(conflict(&peer, 4));
    let remove = QualityIntent {
        mutation: QualityMutation::Drop {
            name: "positive".into(),
            rule_id: 3,
        },
        ..original.clone()
    };
    for changed in 0..4 {
        let mut altered = remove.clone();
        match changed {
            0 => altered.principal = "sam".into(),
            1 => altered.target.tenant = "other".into(),
            2 => altered.target.catalog_incarnation = "replacement".into(),
            _ => altered.target.table_uuid = [8; 16],
        }
        assert!(conflict(&altered, 4));
    }
    let deletion = propose(&remove, 4, 64).ok().unwrap();
    let stale = propose(&remove, 5, 64).ok().unwrap();
    assert_eq!(db.commit(deletion).unwrap(), CommitOutcome::Applied);
    let replacement = propose(&peer, 5, 64).ok().unwrap();
    assert_eq!(db.commit(replacement).unwrap(), CommitOutcome::Applied);
    assert_eq!(db.commit(stale).unwrap(), CommitOutcome::CompareFailed);
    assert!(conflict(&remove, 6));
    let retained = db
        .read(Family::State, &quality_retired_key(2, 3).unwrap())
        .unwrap()
        .unwrap();
    assert!(
        matches!(QualityCell::decode(&retained).unwrap(),(4,QualityCell::Retired(v)) if v.rule_id==3 && v.table_uuid==[7;16])
    );
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn lance_owner_is_selected_from_the_current_head_and_cannot_follow_a_replacement() {
    use crate::source::{
        publication::tests::lance_fixture,
        table::identity::{binding, resolve},
    };
    use meta_protocol::source::{catalog::CatalogCell, publication::SourceCell};
    let (path, db, limits) = source_test_db("lance-quality-owner");
    let (catalog, head, acl) = lance_fixture();
    let route = meta_protocol::command::MetaScopeRoute {
        cluster_incarnation: b"cluster".to_vec(),
        group_id: b"group".to_vec(),
        scope_id: meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
        owner_epoch: 1,
        directory_revision: 1,
        authority_epoch: 2,
    };
    let crypto = rustls::crypto::aws_lc_rs::default_provider();
    let origin = &head.source;
    let incarnation = &origin.deployment_incarnation;
    let name = &origin.table;
    let mut batch = AtomicBatch::new(limits);
    for cell in acl {
        batch
            .put(
                Family::State,
                &cell.identity().key(2).unwrap(),
                &cell.encode(1).unwrap(),
            )
            .unwrap();
    }
    let catalog = CatalogCell::Current(catalog);
    batch
        .put(
            Family::State,
            &catalog.key(2).unwrap(),
            &catalog.encode(2).unwrap(),
        )
        .unwrap();
    let first_head = SourceCell::Head(head.clone());
    batch
        .put(
            Family::State,
            &first_head.key(2).unwrap(),
            &first_head.encode(2).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let mut create = intent("writer");
    create.target.catalog_incarnation = incarnation.clone();
    let now = InstantValue {
        epoch_second: 3,
        nano: 0,
    };
    {
        let view = db.read_view().unwrap();
        let mut selected = cut(&view, 3, 64);
        assert!(resolve(&mut selected, name, incarnation, "outsider")
            .unwrap()
            .is_none());
        assert!(resolve(&mut selected, name, "old", "writer")
            .unwrap()
            .is_none());
        let mut foreign = name.clone();
        foreign.tenant = "another".into();
        assert!(resolve(&mut selected, &foreign, incarnation, "writer")
            .unwrap()
            .is_none());
        assert!(binding(&mut selected, &create.target, "writer", true)
            .unwrap()
            .is_none());
        let (id, owner) = resolve(&mut selected, name, incarnation, "writer")
            .unwrap()
            .unwrap();
        assert_eq!(id, origin.table_uuid().unwrap());
        assert_eq!(owner.lance.as_deref(), Some(origin));
        create.target.table_uuid = id;
        let bound = binding(&mut selected, &create.target, "writer", true)
            .unwrap()
            .unwrap();
        assert!(selected.lance_rules_absent(origin).unwrap());
        assert!(selected.permits_blob_preparation(&head, "unmeasured", [3; 32], &route, now, &crypto).unwrap());
        let mut scheduled = create.clone();
        let QualityMutation::Create(definition) = &mut scheduled.mutation else {
            unreachable!()
        };
        definition.schedule = Some("0 0 1 * * ?".into());
        assert!(matches!(
            plan(&mut selected, &scheduled, &bound, 3, now),
            Err(PlanError::Denied)
        ));
        let (changes, _) = plan(&mut selected, &create, &bound, 3, now).ok().unwrap();
        let mut batch = AtomicBatch::new(limits);
        stage(&selected, changes, &mut batch);
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    }
    let mut renamed = origin.clone();
    renamed.table.table = "renamed".into();
    renamed.deployment_revision += 1;
    assert_eq!(renamed.table_uuid().unwrap(), create.target.table_uuid);
    renamed.dataset_uri = "s3://bucket/moved".into();
    assert_eq!(renamed.table_uuid().unwrap(), create.target.table_uuid);
    assert_ne!(
        renamed.table_root_sha256().unwrap(),
        origin.table_root_sha256().unwrap()
    );
    let mut next = head.clone();
    next.source.generation += 1;
    {
        let view = db.read_view().unwrap();
        let mut selected = cut(&view, 4, 64);
        assert!(!selected.lance_rules_absent(origin).unwrap());
        assert!(!selected.permits_blob_preparation(&head, "unmeasured", [3; 32], &route, now, &crypto).unwrap());
        let rule = selected.quality_rule(3).unwrap().unwrap();
        assert!(rule.owner.matches(&create.target));
        let retired = QualityCell::Retired(rule.owner.clone());
        assert_eq!(
            QualityCell::decode(&retired.encode(4).unwrap()).unwrap(),
            (4, retired)
        );
        for changed in [renamed, next.source.clone()] {
            let mut forged = rule.owner.clone();
            forged.lance = Some(Box::new(changed));
            assert!(QualityCell::Retired(forged).encode(4).is_err());
        }
        let next = SourceCell::Head(next.clone());
        let mut batch = AtomicBatch::new(limits);
        batch
            .put(
                Family::State,
                &next.key(2).unwrap(),
                &next.encode(4).unwrap(),
            )
            .unwrap();
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        assert!(binding(&mut selected, &create.target, "writer", true)
            .unwrap()
            .is_some());
    }
    {
        let view = db.read_view().unwrap();
        let mut selected = cut(&view, 5, 64);
        let (id, _) = resolve(&mut selected, name, incarnation, "writer")
            .unwrap()
            .unwrap();
        assert_ne!(id, create.target.table_uuid);
        assert!(binding(&mut selected, &create.target, "writer", true)
            .unwrap()
            .is_none());
        assert!(selected.lance_rules_absent(&next.source).unwrap());
    }
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn lance_name_ranges_bound_tenant_deployment_and_schema_before_reading_rows() {
    use crate::source::{
        load_acl, publication::tests::lance_fixture, snapshot::SourceSnapshotProof,
        table::names::visible_names,
    };
    use meta_protocol::{
        managed::iceberg::VisibleNames,
        source::publication::{validate_source_relative_record, SourceCell},
    };
    let (path, db, limits) = source_test_db("lance-names");
    let (catalog, head, acl) = lance_fixture();
    let mut batch = AtomicBatch::new(limits);
    for cell in acl {
        batch
            .put(
                Family::State,
                &cell.identity().key(2).unwrap(),
                &cell.encode(1).unwrap(),
            )
            .unwrap();
    }
    let mut proof = SourceSnapshotProof::new(10, 1024 * 1024).unwrap();
    for (i, table) in ["zz", "z", "alphabet", "other", "foreign", "old"]
        .into_iter()
        .enumerate()
    {
        let mut copy = head.clone();
        let source = &mut copy.source;
        source.table.table = table.to_owned();
        source.table_id = format!("source-{i}");
        source.dataset_uri = format!("s3://bucket/{i}");
        match table {
            "other" => source.table.schema = "other".into(),
            "foreign" => source.table.tenant = "foreign".into(),
            "old" => source.deployment_incarnation = "expired".into(),
            _ => {}
        }
        let cell = SourceCell::Head(copy);
        let key = cell.key(2).unwrap();
        let raw = cell.encode(2).unwrap();
        let row = validate_source_relative_record(false, &key[9..], &raw).unwrap();
        let mut old = key[9..].to_vec();
        old[1] = 1;
        assert!(validate_source_relative_record(false, &old, &raw).is_err());
        proof.observe(&row, key.len() + raw.len()).unwrap();
        batch.put(Family::State, &key, &raw).unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let read = |schema: Option<&str>, bound| {
        let view = db.read_view().unwrap();
        let mut selected = cut(&view, 3, bound);
        let owned = load_acl(&mut selected, "tenant", "writer")
            .unwrap()
            .unwrap();
        let refs = owned.refs();
        let acl = owned
            .view(&refs)
            .scope_privileges("writer", "tenant")
            .unwrap();
        let mut projection = VisibleNames {
            namespace: schema.map(str::to_owned),
            authorization_revision: 1,
            names: vec![],
        };
        let initial = selected.raw.len();
        let visible = visible_names(&mut selected, &catalog, "tenant", &acl, &mut projection)?;
        Ok::<_, std::io::Error>((visible, projection.names, selected.raw.len() - initial))
    };
    let (visible, names, visited) = read(Some("raw"), 8).unwrap();
    assert!(visible);
    assert_eq!(names, ["alphabet", "z", "zz"]);
    assert_eq!(visited, 3);
    assert!(read(Some("raw"), 7).is_err());
    assert_eq!(read(Some("other"), 8).unwrap(), (false, vec![], 0));
    let mut copy = head.clone();
    copy.source.table.table = "different".into();
    copy.source.table_id = "source-0".into();
    let cell = SourceCell::Head(copy.clone());
    let check = |p: &mut SourceSnapshotProof, cell: SourceCell| {
        let key = cell.key(2).unwrap();
        let raw = cell.encode(2).unwrap();
        let row = validate_source_relative_record(false, &key[9..], &raw).unwrap();
        p.observe(&row, key.len() + raw.len())
    };
    assert!(check(&mut proof, cell).is_err());
    copy.source.table_id = "fresh".into();
    copy.source.dataset_uri = "s3://bucket/0".into();
    assert!(check(&mut proof, SourceCell::Head(copy)).is_err());
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn paimon_names_require_the_current_owner_and_a_complete_authorized_range() {
    use crate::source::{load_acl, publication::tests::lance_fixture, table::names::visible_names};
    use meta_protocol::{
        managed::{format::ManagedNativeAuthority, iceberg::VisibleNames},
        source::{
            acl::AclCell,
            catalog::CatalogDescriptor,
            paimon::{PaimonCell, PaimonDeclaration},
            publication::SourceCell,
        },
    };

    let (path, db, limits) = source_test_db("paimon-names");
    let (mut catalog, head, cells) = lance_fixture();
    catalog.provider = "paimon".into();
    catalog.storage.as_mut().unwrap().provider = "paimon".into();
    catalog.native_format_owner = Some(ManagedNativeAuthority::InternalMetaManaged {
        namespace_id: b"owner".to_vec(),
    });
    let mut batch = AtomicBatch::new(limits);
    for mut cell in cells {
        if let AclCell::RoleGrants(role) = &mut cell {
            role.grants[0].schema = None;
        }
        batch
            .put(
                Family::State,
                &cell.identity().key(2).unwrap(),
                &cell.encode(1).unwrap(),
            )
            .unwrap();
    }
    for (id, schema) in [(1u8, "raw"), (2, "restricted")] {
        let mut table = head.source.table.clone();
        table.schema = schema.into();
        let pair = format!("{id:02x}{id:02x}");
        let declaration = PaimonDeclaration {
            table,
            incarnation: catalog.incarnation.clone(),
            catalog_revision: catalog.revision,
            uuid: [id; 16],
            root: format!("s3://bucket/pg-{pair}{pair}-{pair}-{pair}-{pair}-{pair}{pair}{pair}"),
            storage_namespace_sha256: [3; 32],
            native_namespace: b"owner".to_vec(),
            fingerprint: [4; 32],
            schema_sha256: [5; 32],
            owner: "writer".into(),
            execution_id: format!("create-{id}"),
        };
        let cell = SourceCell::Paimon(Box::new(PaimonCell::Declaration(Box::new(declaration))));
        batch
            .put(
                Family::State,
                &cell.key(2).unwrap(),
                &cell.encode(2).unwrap(),
            )
            .unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let read = |descriptor: &CatalogDescriptor, schema: Option<&str>, bound| {
        let view = db.read_view().unwrap();
        let mut selected = cut(&view, 3, bound);
        let owned = load_acl(&mut selected, "tenant", "writer")
            .unwrap()
            .unwrap();
        let refs = owned.refs();
        let acl = owned
            .view(&refs)
            .scope_privileges("writer", "tenant")
            .unwrap();
        let mut projection = VisibleNames {
            namespace: schema.map(str::to_owned),
            authorization_revision: 1,
            names: vec![],
        };
        let visible = visible_names(&mut selected, descriptor, "tenant", &acl, &mut projection)?;
        Ok::<_, std::io::Error>((visible, projection.names))
    };
    assert_eq!(read(&catalog, None, 7).unwrap(), (true, vec!["raw".into()]));
    assert!(read(&catalog, None, 6).is_err());
    assert_eq!(
        read(&catalog, Some("raw"), 6).unwrap(),
        (true, vec!["events".into()])
    );
    assert_eq!(
        read(&catalog, Some("restricted"), 5).unwrap(),
        (false, vec![])
    );
    let mut other = catalog.clone();
    other.native_format_owner = Some(ManagedNativeAuthority::ExternalProvider);
    assert_eq!(read(&other, None, 7).unwrap(), (false, vec![]));
    other.native_format_owner = Some(ManagedNativeAuthority::InternalMetaManaged {
        namespace_id: b"different".to_vec(),
    });
    assert!(read(&other, None, 7).is_err());
    catalog.incarnation = "replacement".into();
    assert_eq!(read(&catalog, None, 7).unwrap(), (true, vec![]));
    assert_eq!(read(&catalog, Some("raw"), 7).unwrap(), (false, vec![]));
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
