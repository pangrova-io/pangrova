// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::tests::source_test_db;
use meta_common::digest::sha256;
use meta_protocol::{
    source::acl::TableIdentity,
    storage::{PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{
    AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, GroupDirectory, StorageIdentity,
};

fn candidate(name: &str, id: u8) -> DeclarationRow {
    let uuid = [id; 16];
    let hex = format!("{:032x}", u128::from_be_bytes(uuid));
    let schema = format!(r#"{{"id":0,"fields":[{{"id":0,"name":"{name}","type":"BIGINT"}}]}}"#);
    let declaration = PaimonDeclaration {
        table: TableIdentity {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            schema: "db".into(),
            table: "docs".into(),
        },
        incarnation: "incarnation".into(),
        catalog_revision: 1,
        uuid,
        root: format!(
            "s3://bucket/pg-{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        ),
        storage_namespace_sha256: [3; 32],
        native_namespace: b"owner".to_vec(),
        fingerprint: sha256(name.as_bytes()),
        schema_sha256: sha256(schema.as_bytes()),
        owner: "writer".into(),
        execution_id: name.into(),
    };
    registration_row(
        &declaration,
        schema.as_bytes(),
        PaimonReferenceRevision::from_sequence(1).unwrap(),
    )
    .unwrap()
}

// The same actual ConditionalRow -> selected preimages -> AtomicBatch path as CREATE. Foreground and
// current grant checks are exercised separately by IndependentPaimonRegistrationE2ETest's two JDBC clients.
fn proposed(db: &GroupDb, limits: BatchLimits, row: &DeclarationRow) -> Option<AtomicBatch> {
    let view = db.read_view().unwrap();
    let mut selected = Selected::at_prior(
        &view,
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
            scan_records: 32,
            scan_bytes: 1024 * 1024,
        },
    );
    let changes = selected.plan_row(None, Some(row), 11).unwrap()?;
    let mut batch = AtomicBatch::new(limits);
    selected.compare(&mut batch).unwrap();
    for change in changes {
        match change {
            Change::Put(key, value) => batch.put(Family::State, &key, &value).unwrap(),
            Change::Delete(_) => panic!("A native CREATE may not remove another original"),
        }
    }
    Some(batch)
}

#[test]
fn competing_original_schema_registration_cannot_leave_any_loser_cell_after_reopen() {
    const NAME: &str = "paimon-competing-register";
    let (root, db, limits) = source_test_db(NAME);
    let winner = candidate("first_value", 1);
    let loser = candidate("second_value", 2);
    let first = proposed(&db, limits, &winner).unwrap();
    let second = proposed(&db, limits, &loser).unwrap();
    assert_eq!(db.commit(first).unwrap(), CommitOutcome::Applied);
    assert_eq!(db.commit(second).unwrap(), CommitOutcome::CompareFailed);
    drop(db);
    let database = GroupDirectory::new(&root, std::ffi::OsStr::new("db")).unwrap();
    let identity = StorageIdentity::new(
        format!("test-source-{NAME}").as_bytes(),
        b"test-format",
        128,
    )
    .unwrap();
    let db = GroupDb::open_existing(&database, &identity, limits).unwrap();
    assert!(proposed(&db, limits, &loser).is_none());
    let winners: std::collections::BTreeMap<_, _> = winner
        .records()
        .into_iter()
        .map(|cell| (cell.key(2).unwrap(), cell.encode(11).unwrap()))
        .collect();
    assert_eq!(winners.len(), 4);
    for (key, value) in &winners {
        assert_eq!(db.read(Family::State, key).unwrap().as_ref(), Some(value));
    }
    let mut shared = 0;
    let mut independent = 0;
    for cell in loser.records() {
        let key = cell.key(2).unwrap();
        let stored = db.read(Family::State, &key).unwrap();
        if let Some(winning) = winners.get(&key) {
            assert_eq!(stored.as_ref(), Some(winning));
            assert_ne!(stored, Some(cell.encode(11).unwrap()));
            shared += 1;
        } else {
            assert_eq!(stored, None);
            independent += 1;
        }
    }
    assert!(shared > 0 && independent > 0);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
