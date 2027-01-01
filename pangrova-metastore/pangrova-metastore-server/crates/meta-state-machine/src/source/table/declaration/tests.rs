// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{load_acl, publication::tests::lance_fixture, tests::source_test_db};
use meta_common::digest::sha256;
use meta_protocol::{
    command::InstantValue,
    managed::format::ManagedNativeAuthority,
    managed::iceberg::{ManagedIcebergCatalogQuery, ManagedIcebergCatalogRead},
    source::paimon::{Evolution, PaimonDeclaration},
    source::quality::{QualityScope, QualityTarget},
    storage::{PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, CommitOutcome, Family, ReadView};
use PaimonSchemaPurpose::{Alter, Append, Describe};

fn put(batch: &mut AtomicBatch, cell: SourceCell, revision: u64) {
    batch
        .put(
            Family::State,
            &cell.key(2).unwrap(),
            &cell.encode(revision).unwrap(),
        )
        .unwrap();
}

fn selected<'a, 'v>(view: &'a ReadView<'v>, records: usize) -> Selected<'a, 'v> {
    Selected::at_prior(
        view,
        2,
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
        crate::ApplyLimits {
            max_anchors: 10,
            max_receipt_bytes: 32768,
            scan_records: records,
            scan_bytes: 1024 * 1024,
        },
    )
}

fn read(
    view: &ReadView<'_>,
    catalog: &CatalogDescriptor,
    purpose: PaimonSchemaPurpose,
    records: usize,
) -> io::Result<Option<ManagedPaimonSchemaRead>> {
    let mut selected = selected(view, records);
    let owned = load_acl(&mut selected, "tenant", "writer")?.unwrap();
    let refs = owned.refs();
    let acl = owned
        .view(&refs)
        .scope_privileges("writer", "tenant")
        .unwrap();
    authorized(
        &mut selected,
        catalog,
        "tenant",
        &acl,
        "raw",
        "events",
        &owned.direct_roles,
        purpose,
    )
}

fn set_acl(batch: &mut AtomicBatch, grant: &str, revision: u64) {
    let (_, _, cells) = lance_fixture();
    for mut cell in cells {
        match &mut cell {
            AclCell::RoleGrants(role) => role.grants[0].privilege = grant.into(),
            AclCell::AuthorizationRevision(value) => *value = revision,
            _ => {}
        }
        batch
            .put(
                Family::State,
                &cell.identity().key(2).unwrap(),
                &cell.encode(revision).unwrap(),
            )
            .unwrap();
    }
}

fn require_empty_foreground(schema: &ManagedPaimonSchemaRead) {
    let mut view = ManagedIcebergCatalogRead {
        catalog: schema.declaration.table.catalog.clone(),
        catalog_incarnation: schema.declaration.incarnation.clone(),
        catalog_revision: schema.declaration.catalog_revision,
        present: true,
        paimon_schema: Some(schema.clone()),
        visible_names: None,
        retained_original: None,
        namespaces: vec![],
        tables: vec![],
    };
    let query = |table: &str, purpose| ManagedIcebergCatalogQuery::PaimonSchema {
        namespace: "raw".into(),
        table: table.into(),
        purpose,
    };
    let exact = query("events", PaimonSchemaPurpose::Read);
    view.require_query_bounds("tenant", &exact).unwrap();
    assert!(view.require_bounds().is_err());
    assert!(view.require_query_bounds("other", &exact).is_err());
    assert!(view.require_query_bounds("tenant", &query("other", PaimonSchemaPurpose::Read)).is_err());
    for purpose in [Describe, Append, Alter, PaimonSchemaPurpose::Dataset(1)] {
        assert!(view.require_query_bounds("tenant", &query("events", purpose)).is_err());
    }
    view.paimon_schema.as_mut().unwrap().declaration_sha256 = [0; 32];
    assert!(view.require_query_bounds("tenant", &exact).is_err());
}

#[test]
fn paimon_schema_requires_a_complete_creation_cut_and_the_exact_purpose() {
    // Five ACL records, its revision, declaration + schema, two name reservations,
    // UUID name and retirement checks, evolution, and the real publication head.
    const COMPLETE: usize = 14;
    let (path, db, limits) = source_test_db("paimon-schema");
    let (mut catalog, head, _) = lance_fixture();
    catalog.provider = "paimon".into();
    catalog.storage.as_mut().unwrap().provider = "paimon".into();
    catalog.native_format_owner = Some(ManagedNativeAuthority::InternalMetaManaged {
        namespace_id: b"owner".to_vec(),
    });
    let initial = br#"{"id":0}"#.to_vec();
    let declaration = Box::new(PaimonDeclaration {
        table: head.source.table,
        incarnation: catalog.incarnation.clone(),
        catalog_revision: catalog.revision,
        uuid: [1; 16],
        root: "s3://bucket/pg-01010101-0101-0101-0101-010101010101".into(),
        storage_namespace_sha256: [3; 32],
        native_namespace: b"owner".to_vec(),
        fingerprint: [4; 32],
        schema_sha256: sha256(&initial),
        owner: "writer".into(),
        execution_id: "create".into(),
    });
    let mut batch = AtomicBatch::new(limits);
    let deployed = CatalogCell::Current(catalog.clone());
    batch
        .put(
            Family::State,
            &deployed.key(2).unwrap(),
            &deployed.encode(2).unwrap(),
        )
        .unwrap();
    set_acl(&mut batch, "SELECT", 1);
    let mut cells = vec![
        PaimonCell::Declaration(declaration.clone()),
        PaimonCell::Schema(
            declaration.clone(),
            initial.clone(),
            meta_protocol::managed::format::PaimonReferenceRevision::from_sequence(9).unwrap(),
        ),
    ];
    cells.extend(
        NativeNameIndex::for_head(&declaration.identity(), ManagedFormat::Paimon)
            .unwrap()
            .into_iter()
            .map(PaimonCell::Reservation),
    );
    let root = SourceCell::Paimon(Box::new(cells.pop().unwrap()));
    for cell in cells {
        put(&mut batch, SourceCell::Paimon(Box::new(cell)), 2);
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert!(read(&db.read_view().unwrap(), &catalog, Describe, COMPLETE)
        .unwrap()
        .is_none());
    let mut batch = AtomicBatch::new(limits);
    put(&mut batch, root.clone(), 2);
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let original = db.read_view().unwrap();
    assert!(read(&original, &catalog, Alter, COMPLETE).unwrap().is_none());
    assert!(read(&original, &catalog, Append, COMPLETE).unwrap().is_none());
    assert!(read(&original, &catalog, Describe, COMPLETE - 1).unwrap().is_none());
    let zero = read(&original, &catalog, Describe, COMPLETE).unwrap().unwrap();
    assert!(!zero.raw_read);
    assert!(zero.publication.is_none());
    assert!(read(&original, &catalog, PaimonSchemaPurpose::Read, 32).unwrap().is_none());
    assert_eq!(zero.reference_revision.sequence().unwrap(), Some(9));
    assert_eq!(zero.schema_id, 0);
    assert_eq!(zero.schema_revision, 2);
    assert_eq!(zero.schema_json, initial);
    assert_eq!(zero.authorization_revision, 1);
    let mut wrong = catalog.clone();
    wrong.revision += 1;
    assert!(read(&original, &wrong, Describe, COMPLETE).unwrap().is_none());
    wrong = catalog.clone();
    wrong.native_format_owner = Some(ManagedNativeAuthority::ExternalProvider);
    assert!(read(&original, &wrong, Describe, COMPLETE).unwrap().is_none());
    let mut batch = AtomicBatch::new(limits);
    set_acl(&mut batch, "ALL", 2);
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let both = db.read_view().unwrap();
    let append = read(&both, &catalog, Append, COMPLETE).unwrap().unwrap();
    // A table grant alone was denied above. Only the exact original raw-read slot claimed
    // in the creation transaction may now return zero, never a made-up first publication.
    {
        let direct = load_acl(&mut selected(&both, 32), "tenant", "writer")
            .unwrap().unwrap().direct_roles;
        let mut policy = meta_protocol::source::acl::PaimonReadPolicy {
            table: declaration.table.clone(),
            catalog_incarnation: declaration.incarnation.clone(),
            catalog_revision: declaration.catalog_revision,
            principal: "writer".into(),
            authorization_revision: 2,
            direct_roles: direct.roles.clone(),
            fingerprint: declaration.fingerprint,
            claimed: Some((declaration.uuid, declaration.schema_sha256)),
        };
        for (matches, claimed) in [(true, policy.claimed), (false, Some(([7; 16], declaration.schema_sha256)))] {
            policy.claimed = claimed;
            let cell = AclCell::PaimonRead(Box::new(policy.clone()));
            let mut write = AtomicBatch::new(limits);
            write.put(Family::State, &cell.identity().key(2).unwrap(), &cell.encode(2).unwrap()).unwrap();
            assert_eq!(db.commit(write).unwrap(), CommitOutcome::Applied);
            let checked = db.read_view().unwrap();
            assert!(read(&checked, &catalog, PaimonSchemaPurpose::Read, COMPLETE + 1).unwrap().is_none());
            let value = read(&checked, &catalog, PaimonSchemaPurpose::Read, COMPLETE + 2).unwrap();
            assert_eq!(value.is_some(), matches);
            if let Some(empty) = value {
                assert!(empty.raw_read && empty.publication.is_none());
                require_empty_foreground(&empty);
                assert_eq!(empty.reference_revision, append.reference_revision);
                assert_eq!(empty.declaration.uuid, declaration.uuid);
                // A -> B -> A: UUID, schema and name agree again, but the first
                // signed read slot did not bind this return to the old spelling.
                let mut rebound = AtomicBatch::new(limits);
                let mut alias = declaration.table.clone();
                alias.table = "moved".into();
                put(&mut rebound, SourceCell::Paimon(Box::new(
                    PaimonCell::HistoricalName(declaration.clone(), alias.clone()))), 3);
                for row in [
                    PaimonCell::Binding(declaration.clone(), declaration.table.clone()),
                    PaimonCell::CurrentName(declaration.clone(), declaration.table.clone()),
                ] {
                    put(&mut rebound, SourceCell::Paimon(Box::new(row)), 4);
                }
                assert_eq!(db.commit(rebound).unwrap(), CommitOutcome::Applied);
                let restored = db.read_view().unwrap();
                let current = read(&restored, &catalog, Describe, 32).unwrap().unwrap();
                assert_eq!(current.binding_revision, Some(4));
                assert_eq!(current.schema_revision, empty.schema_revision);
                assert_ne!(current.ddl_digest().unwrap(), empty.ddl_digest().unwrap());
                assert!(read(&restored, &catalog, PaimonSchemaPurpose::Read, 32).unwrap().is_none());
                let mut reset = AtomicBatch::new(limits);
                put(&mut reset, SourceCell::Paimon(Box::new(
                    PaimonCell::Declaration(declaration.clone()))), 2);
                reset.delete(Family::State, &retirement::current_name_key(2, declaration.uuid).unwrap()).unwrap();
                reset.delete(Family::State,
                    &retirement::historical_name_key(2, declaration.uuid, &alias).unwrap()).unwrap();
                assert_eq!(db.commit(reset).unwrap(), CommitOutcome::Applied);
            }
            assert!(read(&checked, &catalog, PaimonSchemaPurpose::Dataset(1), 32).unwrap().is_none());
        }
    }
    {
        // Restricted Paimon policy: exact success, stale/no-fallback, and identity refusals.
        let direct = load_acl(&mut selected(&both, 32), "tenant", "writer")
            .unwrap().unwrap().direct_roles;
        let mut restricted = meta_protocol::source::acl::PaimonRestrictedReadPolicy {
            table: declaration.table.clone(),
            catalog_incarnation: declaration.incarnation.clone(),
            catalog_revision: declaration.catalog_revision,
            principal: "writer".into(),
            authorization_revision: 2,
            direct_roles: direct.roles.clone(),
            fingerprint: declaration.fingerprint,
            claimed: Some((declaration.uuid, declaration.schema_sha256)),
            row_filter: Some("id>0".into()),
            columns: vec![
                meta_protocol::source::acl::ReadColumn {
                    field_id: 0, name: "id".into(), readable: true, mask: None,
                },
                meta_protocol::source::acl::ReadColumn {
                    field_id: 1, name: "name".into(), readable: true, mask: Some("hide(name)".into()),
                },
            ],
        };
        let replace = |policy: &meta_protocol::source::acl::PaimonRestrictedReadPolicy| {
            let cell = AclCell::PaimonRestrictedRead(Box::new(policy.clone()));
            let mut write = AtomicBatch::new(limits);
            write.put(Family::State, &cell.identity().key(2).unwrap(), &cell.encode(2).unwrap()).unwrap();
            assert_eq!(db.commit(write).unwrap(), CommitOutcome::Applied);
        };
        replace(&restricted);
        let checked = db.read_view().unwrap();
        let value = read(&checked, &catalog, PaimonSchemaPurpose::Read, 64).unwrap().unwrap();
        assert!(value.raw_read && value.publication.is_none());
        require_empty_foreground(&value);
        let policy = value.read_policy.as_ref().unwrap();
        assert_eq!(policy.row_filter.as_deref(), Some("id>0"));
        assert_eq!(policy.columns.len(), 2);
        assert_eq!(policy.columns[0].field_id, 0);
        assert_eq!(policy.columns[1].mask.as_deref(), Some("hide(name)"));
        drop(checked);
        drop(value);
        // A changed claimed digest fails closed.
        restricted.claimed = Some((declaration.uuid, [5; 32]));
        replace(&restricted);
        assert!(read(&db.read_view().unwrap(), &catalog, PaimonSchemaPurpose::Read, 64).unwrap().is_none());
        // A valid whole-table cell never overrides a stale restricted cell for the same writer.
        restricted.claimed = Some((declaration.uuid, declaration.schema_sha256));
        let old = AclCell::PaimonRead(Box::new(meta_protocol::source::acl::PaimonReadPolicy {
            table: declaration.table.clone(),
            catalog_incarnation: declaration.incarnation.clone(),
            catalog_revision: declaration.catalog_revision,
            principal: "writer".into(),
            authorization_revision: 2,
            direct_roles: direct.roles.clone(),
            fingerprint: declaration.fingerprint,
            claimed: Some((declaration.uuid, declaration.schema_sha256)),
        }));
        let mut write = AtomicBatch::new(limits);
        write.put(Family::State, &old.identity().key(2).unwrap(), &old.encode(2).unwrap()).unwrap();
        assert_eq!(db.commit(write).unwrap(), CommitOutcome::Applied);
        restricted.fingerprint = [6; 32];
        replace(&restricted);
        assert!(read(&db.read_view().unwrap(), &catalog, PaimonSchemaPurpose::Read, 64).unwrap().is_none());
        restricted.fingerprint = declaration.fingerprint;
        restricted.authorization_revision = 1;
        replace(&restricted);
        assert!(read(&db.read_view().unwrap(), &catalog, PaimonSchemaPurpose::Read, 64).unwrap().is_none());
        restricted.authorization_revision = 2;
        // Remove the writer's restricted cell; another tenant/principal/incarnation cell never widens it.
        let writer_cell = AclCell::PaimonRestrictedRead(Box::new(restricted.clone()));
        let mut write = AtomicBatch::new(limits);
        write.delete(Family::State, &writer_cell.identity().key(2).unwrap()).unwrap();
        let mut foreign = restricted.clone();
        foreign.principal = "other".into();
        let foreign_cell = AclCell::PaimonRestrictedRead(Box::new(foreign));
        write.put(Family::State, &foreign_cell.identity().key(2).unwrap(),
            &foreign_cell.encode(2).unwrap()).unwrap();
        let mut other_tenant = restricted.clone();
        other_tenant.table.tenant = "other".into();
        let tenant_cell = AclCell::PaimonRestrictedRead(Box::new(other_tenant));
        write.put(Family::State, &tenant_cell.identity().key(2).unwrap(),
            &tenant_cell.encode(2).unwrap()).unwrap();
        let mut other_inc = restricted.clone();
        other_inc.catalog_incarnation = "other-inc".into();
        let inc_cell = AclCell::PaimonRestrictedRead(Box::new(other_inc));
        write.put(Family::State, &inc_cell.identity().key(2).unwrap(),
            &inc_cell.encode(2).unwrap()).unwrap();
        assert_eq!(db.commit(write).unwrap(), CommitOutcome::Applied);
        // The old cell is now used for writer because no writer restricted cell exists.
        assert!(read(&db.read_view().unwrap(), &catalog, PaimonSchemaPurpose::Read, 64).unwrap().is_some());
        // Make the old cell stale: neither foreign cell authorizes writer.
        let stale_old = AclCell::PaimonRead(Box::new(meta_protocol::source::acl::PaimonReadPolicy {
            table: declaration.table.clone(),
            catalog_incarnation: declaration.incarnation.clone(),
            catalog_revision: declaration.catalog_revision,
            principal: "writer".into(),
            authorization_revision: 2,
            direct_roles: direct.roles.clone(),
            fingerprint: declaration.fingerprint,
            claimed: Some(([7; 16], declaration.schema_sha256)),
        }));
        let mut write = AtomicBatch::new(limits);
        write.put(Family::State, &stale_old.identity().key(2).unwrap(), &stale_old.encode(2).unwrap()).unwrap();
        assert_eq!(db.commit(write).unwrap(), CommitOutcome::Applied);
        assert!(read(&db.read_view().unwrap(), &catalog, PaimonSchemaPurpose::Read, 64).unwrap().is_none());
        // Clean up old/foreign cells so later assertions observe their original state.
        let mut write = AtomicBatch::new(limits);
        write.delete(Family::State, &stale_old.identity().key(2).unwrap()).unwrap();
        write.delete(Family::State, &foreign_cell.identity().key(2).unwrap()).unwrap();
        write.delete(Family::State, &tenant_cell.identity().key(2).unwrap()).unwrap();
        write.delete(Family::State, &inc_cell.identity().key(2).unwrap()).unwrap();
        assert_eq!(db.commit(write).unwrap(), CommitOutcome::Applied);
    }
    let scope = QualityScope {
        target: QualityTarget {
            tenant: "tenant".into(),
            catalog: catalog.name.clone(),
            catalog_incarnation: catalog.incarnation.clone(),
            schema: "raw".into(),
            table: "events".into(),
            table_uuid: declaration.uuid,
        },
        principal: "writer".into(),
        authorization_revision: 2,
        catalog_revision: catalog.revision,
    };
    let gate = |view: &ReadView<'_>, scope: &QualityScope, revision, limit| {
        selected(view, limit)
            .paimon_initial_roster(
                scope,
                revision,
                InstantValue {
                    epoch_second: 10,
                    nano: 0,
                },
                InstantValue {
                    epoch_second: 11,
                    nano: 0,
                },
                None,
            )
            .unwrap()
    };
    let roster = gate(&both, &scope, 2, 32).unwrap();
    assert!(roster.rows.is_empty());
    assert_eq!(roster.rule_revision, 0);
    assert!(gate(&both, &scope, 3, 32).is_none());
    assert!(gate(&both, &scope, 2, 10).is_none());
    let mut foreign = scope.clone();
    foreign.target.table_uuid = [6; 16];
    assert!(gate(&both, &foreign, 2, 32).is_none());
    let mut stale = scope.clone();
    stale.authorization_revision = 1;
    assert!(gate(&both, &stale, 2, 32).is_none());
    assert_eq!(append.authorization_revision, 2);
    assert_eq!(append.declaration_sha256, zero.declaration_sha256);
    assert!(read(&both, &catalog, Append, COMPLETE - 1).unwrap().is_none());
    let mut batch = AtomicBatch::new(limits);
    set_acl(&mut batch, "ALTER", 3);
    let next = br#"{"id":1}"#.to_vec();
    let mut evolution = Evolution {
        declaration_sha256: declaration.commitment().unwrap(),
        uuid: declaration.uuid,
        fingerprint: [9; 32],
        schema_sha256: sha256(&next),
        schema_json: next.clone(),
        column: "amount".into(),
    };
    put(
        &mut batch,
        SourceCell::PaimonEvolution(Box::new(evolution.clone())),
        3,
    );
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert_eq!(
        read(&original, &catalog, Describe, COMPLETE).unwrap().unwrap(),
        zero
    );
    drop(original);
    let current = db.read_view().unwrap();
    assert!(gate(&current, &scope, 2, 32).is_none());
    assert!(read(&current, &catalog, Describe, COMPLETE).unwrap().is_none());
    assert!(read(&current, &catalog, Alter, COMPLETE - 1).unwrap().is_none());
    assert!(read(&current, &catalog, Append, COMPLETE).unwrap().is_none());
    assert_eq!(read(&both, &catalog, Append, COMPLETE).unwrap().unwrap(), append);
    drop(both);
    let one = read(&current, &catalog, Alter, COMPLETE).unwrap().unwrap();
    assert_eq!(one.schema_id, 1);
    assert_eq!(one.schema_revision, 3);
    assert_eq!(one.schema_json, next);
    assert_eq!(one.authorization_revision, 3);
    assert_eq!(one.declaration_sha256, zero.declaration_sha256);
    let mut response = meta_protocol::managed::iceberg::ManagedIcebergCatalogRead {
        catalog: catalog.name.clone(),
        retained_original: None,
        catalog_incarnation: catalog.incarnation.clone(),
        catalog_revision: catalog.revision,
        present: true,
        visible_names: None,
        paimon_schema: Some(one),
        namespaces: vec![],
        tables: vec![],
    };
    response.require_bounds().unwrap();
    response.visible_names = Some(VisibleNames {
        namespace: None,
        authorization_revision: 3,
        names: vec![],
    });
    assert!(response.require_bounds().is_err());
    response.visible_names = None;
    response.paimon_schema.as_mut().unwrap().schema_json.push(0);
    assert!(response.require_bounds().is_err());
    drop(current);
    let mut batch = AtomicBatch::new(limits);
    evolution.declaration_sha256 = [99; 32];
    put(
        &mut batch,
        SourceCell::PaimonEvolution(Box::new(evolution)),
        4,
    );
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert!(read(&db.read_view().unwrap(), &catalog, Alter, COMPLETE).is_err());
    let mut batch = AtomicBatch::new(limits);
    put(&mut batch, root, 5);
    batch
        .delete(Family::State, &evolution_key(2, declaration.uuid).unwrap())
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert!(read(&db.read_view().unwrap(), &catalog, Alter, COMPLETE).is_err());
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
