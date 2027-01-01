// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::{
    managed::iceberg::{IcebergSnapshot, OrdinaryInitial},
    source::acl::{OrdinaryFirstWritePolicy, OrdinaryReadPolicy},
};

#[test]
fn positive_read_claim_needs_a_native_head_and_never_bypasses_an_exact_policy() {
    let (path, db, limits) = source_test_db("ordinary-positive-read-policy");
    initialize(&db, limits);
    let t = table();
    let mut columns = signed().columns;
    columns[0].mask = None;
    let mut declaration = OrdinaryReadPolicy {
        table: t.table_identity(),
        catalog_incarnation: t.catalog_incarnation.clone(),
        catalog_revision: t.catalog_revision,
        principal: PRINCIPAL.into(),
        authorization_revision: 3,
        direct_roles: vec!["auditor".into()],
        columns,
        claimed: None,
    };
    let check = |grant: &OrdinaryReadPolicy| {
        let cell = AclCell::OrdinaryRead(Box::new(grant.clone()));
        let record = validate_source_relative_record(
            false,
            &cell.identity().key(2).unwrap()[9..],
            &cell.encode(1).unwrap(),
        )
        .unwrap();
        let view = db.read_view().unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let mut recovery =
            SourceSnapshotContext::new(&view, 2, CUT, NOW, &provider, 5, 65536).unwrap();
        recovery.check(&record)
    };
    check(&declaration).unwrap();
    let mut stranger = declaration.clone();
    stranger.direct_roles = vec!["other".into()];
    assert!(check(&stranger).is_err());
    declaration.claimed = Some(t.table_uuid);
    assert!(check(&declaration).is_err()); // Missing UUID index.
    install(&db, limits, [AclCell::OrdinaryRead(Box::new(declaration))]);
    assert!(read(&db.read_view().unwrap(), &t, 3, 32).is_none());
    let mut replacement = t.clone();
    replacement.table_uuid = [9; 16];
    assert!(read(&db.read_view().unwrap(), &replacement, 3, 32).is_none());
    install(&db, limits, [AclCell::IcebergRead(Box::new(signed()))]);
    let original = read(&db.read_view().unwrap(), &t, 3, 32).unwrap();
    assert_eq!(original.row_filter, signed().row_filter);
    assert_eq!(original.columns, signed().columns);
    install(&db, limits, [AclCell::AuthorizationRevision(4)]);
    assert!(read(&db.read_view().unwrap(), &t, 4, 32).is_none());
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn first_write_requires_current_grant_and_original_full_empty_schema_never_positive_read() {
    let (path, db, limits) = source_test_db("ordinary-first-write-policy");
    initialize(&db, limits);
    let mut t = table();
    t.head_revision = 1;
    t.previous_metadata_location = None;
    let mut policy = signed();
    policy.head_revision = 1;
    policy.columns[0].mask = None;
    t.ordinary = Some(Box::new(OrdinaryInitial {
        metadata: policy.metadata,
        fields: [(1, "id".into())].into(),
    }));
    let mut grant = OrdinaryFirstWritePolicy {
        table: t.table_identity(),
        catalog_incarnation: t.catalog_incarnation.clone(),
        catalog_revision: t.catalog_revision,
        principal: PRINCIPAL.into(),
        authorization_revision: 3,
        direct_roles: vec!["auditor".into()],
        columns: policy.columns,
        claimed: None,
    };
    let AclCell::RoleGrants(mut roles) = grants("*") else {
        unreachable!()
    };
    let base = roles.grants[0].clone();
    roles.grants.push(OriginalGrant {
        id: 2,
        privilege: "ALTER".into(),
        ..base.clone()
    });
    roles.grants.push(OriginalGrant {
        id: 3,
        privilege: "INSERT".into(),
        ..base
    });
    install(&db, limits, [AclCell::RoleGrants(roles)]);
    let allow = |target: &ManagedIcebergTable, rev| {
        let view = db.read_view().unwrap();
        let mut cut = Selected::at_prior(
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
                scan_records: 64,
                scan_bytes: 1024 * 1024,
            },
        );
        let acl = load_acl(&mut cut, &target.tenant, PRINCIPAL)
            .unwrap()
            .unwrap();
        let result = cut
            .ordinary_first_write(target, &acl, PRINCIPAL, rev)
            .unwrap();
        assert!(!cut.exhausted);
        result
    };
    assert!(allow(&t, 3).is_none());
    install(
        &db,
        limits,
        [AclCell::OrdinaryFirstWrite(Box::new(grant.clone()))],
    );
    assert!(allow(&t, 3).is_none());
    grant.claimed = Some(t.table_uuid);
    install(&db, limits, [AclCell::OrdinaryFirstWrite(Box::new(grant))]);
    let (selected, proof) = allow(&t, 3).expect("only the original first-write authority");
    assert!(selected.members.is_empty());
    assert_eq!(selected.snapshot_id, 0);
    assert_eq!(
        IcebergSnapshot::ordinary_first_write(&t, proof)
            .unwrap()
            .snapshot_id,
        0
    );
    assert!(IcebergSnapshot::signed_metadata(&t, &selected).is_err());
    assert!(allow(&t, 4).is_none());
    let mut sibling = t.clone();
    sibling.table_uuid = [8; 16];
    assert!(allow(&sibling, 3).is_none());
    sibling = t.clone();
    sibling
        .ordinary
        .as_mut()
        .unwrap()
        .fields
        .insert(2, "extra".into());
    assert!(allow(&sibling, 3).is_none());
    sibling = t.clone();
    sibling.head_revision += 1;
    assert!(allow(&sibling, 3).is_none());
    install(&db, limits, [AclCell::IcebergRead(Box::new(signed()))]);
    assert!(allow(&t, 3).is_none());
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
