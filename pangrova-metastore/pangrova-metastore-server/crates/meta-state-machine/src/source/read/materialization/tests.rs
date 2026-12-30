// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{
    snapshot::SourceSnapshotContext,
    tests::{publication, source_test_db},
};
use meta_protocol::{source::publication::SourceCell, storage::PersistedMembership};
use meta_storage::CommitOutcome;

#[test]
fn directory_observes_one_complete_cut_and_requires_every_generation_index() {
    let name = "materialization-directory";
    let (root, db, bounds) = source_test_db(name);
    let mut batch = AtomicBatch::new(bounds);
    let namespace = |name: &str| {
        SourceCell::ManagedIcebergNamespace(Box::new(
            meta_protocol::managed::iceberg::ManagedIcebergNamespace {
                tenant: "tenant".into(),
                catalog: "lake".into(),
                catalog_incarnation: "lake-1".into(),
                catalog_revision: 2,
                namespace: name.into(),
                revision: 1,
                properties: vec![],
            },
        ))
    };
    let parent = namespace("sales");
    let empty = namespace("warehouse");
    for row in [&parent, &empty] {
        batch
            .put(Family::State, &row.key(2).unwrap(), &row.encode(5).unwrap())
            .unwrap();
    }
    let mut put = |cell: Cell, revision: u64| {
        let bytes = cell.encode(revision).unwrap();
        assert_eq!(Cell::decode(&bytes).unwrap(), (revision, cell.clone()));
        batch
            .put(Family::State, &cell.key(2).unwrap(), &bytes)
            .unwrap();
    };
    put(Cell::Clock("tenant".into()), 9);
    let count = SOURCE_PAGE_RECORDS + 1;
    for i in 1..=count {
        let head = publication(&format!("name_{i:02}"), i as u8);
        put(Cell::Generation(head.id.clone()), 8);
        put(Cell::Head(Box::new(head)), 8);
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    drop(db);
    let path = meta_storage::GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let fixture = meta_storage::StorageIdentity::new(
        format!("test-source-{name}").as_bytes(),
        b"test-format",
        128,
    )
    .unwrap();
    let db = meta_storage::GroupDb::open_existing(&path, &fixture, bounds).unwrap();
    {
        let pinned = db.read_view().unwrap();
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
        let now = InstantValue {
            epoch_second: 12,
            nano: 0,
        };
        let query = PublicationQuery {
            interval:None,
            physical:None,retained:None,
            reader: None,
            history: None,
            tenant: "tenant".into(),
            principal: "alice".into(),
            authorization_revision: 7,
            minimum_publication_revision: 9,
        };
        let run_with_budget =
            |view: &ReadView<'_>, records, bytes, query: &PublicationQuery| -> std::io::Result<_> {
                let mut selected = Selected::at_prior(
                    view,
                    2,
                    applied,
                    membership.clone(),
                    crate::ApplyLimits {
                        max_anchors: 10,
                        max_receipt_bytes: 32768,
                        scan_records: records,
                        scan_bytes: bytes,
                    },
                );
                let result = directory(
                    &mut selected,
                    query,
                    now,
                    now,
                    |_, _| Ok(false),
                    |_, head| Ok(head.id.name.table != "name_02"),
                )?;
                Ok((result, selected.raw.len(), selected.bytes))
            };
        let run = |view: &ReadView<'_>, records, query: &PublicationQuery| {
            run_with_budget(view, records, 1048576, query).map(|(result, _, _)| result)
        };
        let mut guard = Selected::at_prior(
            &pinned,
            2,
            applied,
            membership.clone(),
            crate::ApplyLimits {
                max_anchors: 10,
                max_receipt_bytes: 32768,
                scan_records: 2,
                scan_bytes: 1048576,
            },
        );
        assert!(guard
            .publication_namespace_empty("tenant", "lake", "lake-1", "warehouse")
            .unwrap());
        let mut removal = AtomicBatch::new(bounds);
        guard.compare(&mut removal).unwrap();
        removal
            .delete(Family::State, &empty.key(2).unwrap())
            .unwrap();
        // A first publication in this exact namespace must defeat the already
        // selected DROP, even though its empty range had no heads to compare.
        let mut new_head = publication("first", 255);
        new_head.id.name.schema = "warehouse".into();
        let mut advance = AtomicBatch::new(bounds);
        for row in [
            Cell::Clock("tenant".into()),
            Cell::Generation(new_head.id.clone()),
            Cell::Head(Box::new(new_head)),
        ] {
            advance
                .put(
                    Family::State,
                    &row.key(2).unwrap(),
                    &row.encode(10).unwrap(),
                )
                .unwrap();
        }
        assert_eq!(db.commit(advance).unwrap(), CommitOutcome::Applied);
        assert_eq!(db.commit(removal).unwrap(), CommitOutcome::CompareFailed);
        assert!(db
            .read(Family::State, &empty.key(2).unwrap())
            .unwrap()
            .is_some());
        let records = 2 * count + 1;
        let result = run(&pinned, records, &query).unwrap().unwrap();
        assert_eq!(result.revision, 9);
        assert_eq!(result.rows.len(), count - 1);
        assert_eq!(result.rows[0].id.name.table, "name_01");
        assert_eq!(result.rows[1].id.name.table, "name_03");
        let (same, used, bytes) = run_with_budget(&pinned, records, 1048576, &query).unwrap();
        assert_eq!(used, records);
        assert_eq!(same.unwrap().rows, result.rows);
        let (exact, used, charged) = run_with_budget(&pinned, records, bytes, &query).unwrap();
        assert_eq!(used, records);
        assert_eq!(charged, bytes);
        assert_eq!(exact.unwrap().rows, result.rows);
        assert!(run_with_budget(&pinned, records, bytes - 1, &query)
            .unwrap()
            .0
            .is_none());
        assert!(run(&pinned, records - 1, &query).unwrap().is_none());
        let future = PublicationQuery {
            physical:None,retained:None,
            reader: None,
            minimum_publication_revision: 10,
            ..query.clone()
        };
        assert!(run(&pinned, records, &future).unwrap().is_none());
        let updated = run(&db.read_view().unwrap(), records + 2, &future)
            .unwrap()
            .unwrap();
        assert_eq!(updated.revision, 10);
        assert_eq!(updated.rows.len(), count);
        assert_eq!(updated.rows.last().unwrap().id.name.schema, "warehouse");
        let first = &result.rows[0];
        let cell = Cell::Head(Box::new(first.clone()));
        let record = published::validate_source_relative_record(
            false,
            &cell.key(2).unwrap()[9..],
            &cell.encode(8).unwrap(),
        )
        .unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let validate = |view: &ReadView<'_>| {
            SourceSnapshotContext::new(view, 2, applied, now, &provider, 10, 32768)
                .unwrap()
                .check(&record)
        };
        validate(&pinned).unwrap();
        let mut orphan = AtomicBatch::new(bounds);
        orphan
            .delete(Family::State, &parent.key(2).unwrap())
            .unwrap();
        assert_eq!(db.commit(orphan).unwrap(), CommitOutcome::Applied);
        assert!(validate(&db.read_view().unwrap()).is_err());
        let mut torn = AtomicBatch::new(bounds);
        torn.put(
            Family::State,
            &parent.key(2).unwrap(),
            &parent.encode(5).unwrap(),
        )
        .unwrap();
        torn.delete(Family::State, &first.id.generation_key(2).unwrap())
            .unwrap();
        assert_eq!(db.commit(torn).unwrap(), CommitOutcome::Applied);
        let fresh = db.read_view().unwrap();
        assert!(run(&fresh, records + 2, &query).is_err());
        assert!(validate(&fresh).is_err());
        assert_eq!(
            run(&pinned, records, &query).unwrap().unwrap().rows,
            result.rows
        );
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn key_order_and_immutable_binding_are_canonical() {
    let mut head = publication("annual", 1);
    let z = publication("z", 2);
    assert!(head.id.head_key(1).unwrap() < z.id.head_key(1).unwrap());
    assert_ne!(head.id.head_key(1).unwrap(), head.id.head_key(2).unwrap());
    let mut replacement = head.id.clone();
    replacement.catalog_incarnation = "lake-2".into();
    assert_ne!(
        head.id.head_key(1).unwrap(),
        replacement.head_key(1).unwrap()
    );
    let invalid = |h: &MaterializationHead| Cell::Head(Box::new(h.clone())).encode(8).is_err();
    head.sources.push(head.sources[0].clone());
    assert!(invalid(&head));
    head.sources.pop();
    head.sources[0].tenant = "foreign".into();
    assert!(invalid(&head));
    head.sources[0].tenant = "tenant".into();
    head.publication.version_id = "null".into();
    assert!(invalid(&head));
}

#[test]
fn query_admission_joins_the_exact_committed_tenant_clock() {
    let (root, db, bounds) = source_test_db("query-publication-cut");
    let clock = Cell::Clock("tenant".into());
    let foreign = Cell::Clock("other".into());
    let key = clock.key(2).unwrap();
    let foreign_key = foreign.key(2).unwrap();
    let read = |tenant: &str, prev, batch: &mut AtomicBatch| {
        select_publication_revision(&db.read_view().unwrap(), 2, prev, tenant, batch)
    };
    let observe = |tenant: &str| read(tenant, 1, &mut AtomicBatch::new(bounds)).unwrap();
    let first = observe("tenant");
    assert_eq!(first, Some(0));
    let mut publish = AtomicBatch::new(bounds);
    publish
        .put(Family::State, &key, &clock.encode(1).unwrap())
        .unwrap();
    let mut pending = AtomicBatch::new(bounds);
    assert_eq!(read("tenant", 0, &mut pending).unwrap(), Some(0));
    pending
        .put(Family::State, &foreign_key, &foreign.encode(1).unwrap())
        .unwrap();
    assert_eq!(db.commit(publish).unwrap(), CommitOutcome::Applied);
    assert_eq!(db.commit(pending).unwrap(), CommitOutcome::CompareFailed);
    assert_eq!(observe("tenant"), Some(1));
    assert_eq!(observe("other"), Some(0));
    assert_eq!(first, Some(0));
    assert!(read("tenant", 0, &mut AtomicBatch::new(bounds)).is_err());
    let mut corrupt = AtomicBatch::new(bounds);
    corrupt
        .put(Family::State, &key, &foreign.encode(1).unwrap())
        .unwrap();
    assert_eq!(db.commit(corrupt).unwrap(), CommitOutcome::Applied);
    assert!(read("tenant", 1, &mut AtomicBatch::new(bounds)).is_err());
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
