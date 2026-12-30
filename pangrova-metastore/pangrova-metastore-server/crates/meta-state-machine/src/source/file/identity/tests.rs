// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{snapshot::SourceSnapshotContext, tests::source_test_db};
use meta_protocol::{
    source::{
        acl::{AclCell, Delegations, OriginalGrant, RoleGrants},
        publication::validate_source_relative_record,
    },
    storage::{PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{
    AtomicBatch, BatchLimits, CommitOutcome, Family, GroupDb, GroupDirectory, ReadView,
    StorageIdentity,
};
const CUT: PersistedLogId = PersistedLogId {
    term: 1,
    node_id: 1,
    index: 24,
};
const NOW: InstantValue = InstantValue {
    epoch_second: 100,
    nano: 0,
};
fn selected<'a, 'b>(v: &'a ReadView<'b>) -> Selected<'a, 'b> {
    Selected::at_prior(
        v,
        1,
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
            scan_records: 128,
            scan_bytes: 1 << 20,
        },
    )
}
fn create() -> FileSpaceAction {
    FileSpaceAction::Create {
        space_type: FileSpaceType::Stage,
        catalog: "lake".into(),
        schema: "raw".into(),
        name: "photos".into(),
        external: false,
        storage_profile: String::new(),
        location: String::new(),
        directory_enabled: true,
        comment: String::new(),
        owner: "owner".into(),
        if_not_exists: false,
    }
}
fn check(db: &GroupDb, cell: &SourceCell, at: u64) -> io::Result<()> {
    let view = db.read_view().unwrap();
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut proof = SourceSnapshotContext::new(&view, 1, CUT, NOW, &provider, 128, 1 << 20)?;
    proof.check(
        &validate_source_relative_record(
            false,
            &cell.key(1).unwrap()[9..],
            &cell.encode(at).unwrap(),
        )
        .unwrap(),
    )
}
fn commit(db: &GroupDb, limits: BatchLimits, at: u64, action: FileSpaceAction) -> Vec<SourceCell> {
    let view = db.read_view().unwrap();
    let plan = plan_file_space(&mut selected(&view), 1, &at.to_be_bytes(), NOW, &action)
        .unwrap()
        .unwrap();
    let mut batch = AtomicBatch::new(limits);
    for c in &plan.cells {
        batch
            .put(Family::State, &c.key(1).unwrap(), &c.encode(at).unwrap())
            .unwrap();
    }
    for key in plan.deletes {
        batch.delete(Family::State, &key).unwrap();
    }
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    for c in &plan.cells {
        check(db, c, at).unwrap();
    }
    plan.cells
}
fn visible(db: &GroupDb, target: Option<[u8; 16]>) -> Option<String> {
    let view = db.read_view().unwrap();
    let mut role = RoleGrants {
        role: "reader".into(),
        grants: vec![OriginalGrant {
            id: 3,
            privilege: "READ_STAGE".into(),
            object_type: "STAGE".into(),
            catalog: Some("lake".into()),
            schema: Some("raw".into()),
            table: Some("photos".into()),
            column: None,
            with_grant_option: false,
            cascade_revoke: false,
            granted_by: Some("owner".into()),
            granted_at: NOW,
            parent_grant_id: target.map(|_| 1),
        }],
    };
    let local = target.map(|id| {
        let mut d = Delegations::new("tenant", "reader");
        d.issued = role.grants.clone();
        d.spaces.insert(3, id);
        let raw = AclCell::Delegations(d.clone()).encode(8).unwrap();
        assert_eq!(
            AclCell::decode(&raw).unwrap(),
            (8, AclCell::Delegations(d.clone()))
        );
        d
    });
    selected(&view)
        .grant_bindings(&role, local.as_ref())
        .unwrap()
        .apply(&mut role);
    role.grants.pop().and_then(|g| g.table)
}
#[test]
fn first_and_later_grants_survive_rename_but_not_replacement_or_orphaned_recovery() {
    let (path, db, limits) = source_test_db("file-occupants");
    let a = file_space_id(&1u64.to_be_bytes());
    let b = file_space_id(&3u64.to_be_bytes());
    commit(&db, limits, 1, create());
    assert_eq!(visible(&db, None).as_deref(), Some("photos"));
    let race = db.read_view().unwrap();
    assert_eq!(
        plan_file_space(&mut selected(&race), 1, b"race", NOW, &create())
            .unwrap()
            .err(),
        Some(SourceAuthorityRejection::Conflict)
    );
    drop(race);
    commit(
        &db,
        limits,
        2,
        FileSpaceAction::Rename {
            space_type: FileSpaceType::Stage,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "photos".into(),
            new_name: "old".into(),
        },
    );
    let later = commit(&db, limits, 3, create());
    for id in [None, Some(a)] {
        assert_eq!(visible(&db, id).as_deref(), Some("old"));
    }
    assert_eq!(visible(&db, Some(b)).as_deref(), Some("photos"));
    commit(
        &db,
        limits,
        4,
        FileSpaceAction::Drop {
            space_type: FileSpaceType::Stage,
            catalog: "lake".into(),
            schema: "raw".into(),
            name: "old".into(),
            if_exists: false,
        },
    );
    drop(db);
    let group = GroupDirectory::new(&path, std::ffi::OsStr::new("db")).unwrap();
    let storage = StorageIdentity::new(b"test-source-file-occupants", b"test-format", 128).unwrap();
    let db = GroupDb::open_existing(&group, &storage, limits).unwrap();
    for id in [None, Some(a)] {
        assert_eq!(visible(&db, id), None);
    }
    assert_eq!(visible(&db, Some(b)).as_deref(), Some("photos"));
    for c in &later {
        check(&db, c, 3).unwrap();
    }
    let mut corrupt = AtomicBatch::new(limits);
    corrupt
        .delete(Family::State, &birth_key(1, &b).unwrap())
        .unwrap();
    assert_eq!(db.commit(corrupt).unwrap(), CommitOutcome::Applied);
    assert_eq!(visible(&db, Some(b)), None);
    let assignment = later
        .iter()
        .find(|v| matches!(v,SourceCell::FileIdentity(r) if matches!(**r,Identity::Subsequent(_))))
        .unwrap();
    assert!(check(&db, assignment, 3).is_err());
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
