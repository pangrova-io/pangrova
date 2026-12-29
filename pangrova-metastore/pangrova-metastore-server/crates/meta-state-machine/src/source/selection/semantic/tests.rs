// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{
    source::tests::{semantic_version, source_test_db},
    ApplyLimits,
};
use meta_protocol::{
    source::semantic::{
        plan_create, plan_publish, CreateDecision, PublishDecision, SemanticValidation,
    },
    storage::{PersistedLogId, PersistedMembership, PersistedStoredMembership},
};
use meta_storage::{AtomicBatch, CommitOutcome, Family, ReadView};

fn selected<'a, 'b>(view: &'a ReadView<'b>) -> Selected<'a, 'b> {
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
        ApplyLimits {
            max_anchors: 10,
            max_receipt_bytes: 32768,
            scan_records: 64,
            scan_bytes: 1024 * 1024,
        },
    )
}

fn write(batch: &mut AtomicBatch, cell: SemanticCell, revision: u64) {
    batch
        .put(
            Family::State,
            &cell.key(2).unwrap(),
            &cell.encode(revision).unwrap(),
        )
        .unwrap();
}

fn create(selected: &mut Selected<'_, '_>, candidate: &SemanticVersion, batch: &mut AtomicBatch) {
    let current = selected
        .semantic_version(&candidate.id, candidate.version)
        .unwrap();
    let digest = selected
        .semantic_digest(&candidate.id, &candidate.definition_sha256, None)
        .unwrap();
    assert!(!selected.exhausted);
    let CreateDecision::Insert(index) =
        plan_create(candidate, current.as_deref(), digest.as_ref(), false).unwrap()
    else {
        panic!("expected an insertion")
    };
    assert_eq!(index, candidate.digest_index());
    let changes = selected
        .plan_row(None, Some(candidate), 6)
        .unwrap()
        .unwrap();
    assert_eq!(changes.len(), 2);
    selected.compare(batch).unwrap();
    for change in changes {
        let crate::source::Change::Put(key, value) = change else {
            panic!("insert produced a delete")
        };
        batch.put(Family::State, &key, &value).unwrap();
    }
}

fn publish(
    selected: &mut Selected<'_, '_>,
    v: &SemanticVersion,
    epoch: Option<u64>,
    batch: &mut AtomicBatch,
) {
    let head = selected.semantic_publication(&v.id).unwrap();
    let version = selected.semantic_version(&v.id, v.version).unwrap();
    assert!(!selected.exhausted);
    let PublishDecision::Publish(next) = plan_publish(
        &v.id,
        v.version,
        version.as_deref(),
        head.as_ref(),
        epoch,
        v.owner.clone(),
        v.created_at,
    )
    .unwrap() else {
        panic!("publication not selected")
    };
    selected.compare(batch).unwrap();
    write(
        batch,
        SemanticCell::Publication(next),
        7 + epoch.unwrap_or(0),
    );
}

#[test]
fn concurrent_create_checks_both_absent_keys_and_retains_the_original_generation() {
    let (root, db, limits) = source_test_db("semantic-create");
    let v = semantic_version();
    let mut same_digest = v.clone();
    same_digest.version += 1;
    let mut same_version = v.clone();
    same_version.definition_sha256 = [3; 32];
    same_version.definition.content_sha256 = [3; 32];
    {
        let pinned = db.read_view().unwrap();
        let create_batch = |candidate: &SemanticVersion| {
            let mut batch = AtomicBatch::new(limits);
            create(&mut selected(&pinned), candidate, &mut batch);
            batch
        };
        let original = create_batch(&v);
        let by_digest = create_batch(&same_digest);
        let by_version = create_batch(&same_version);
        assert_eq!(db.commit(original).unwrap(), CommitOutcome::Applied);
        assert_eq!(db.commit(by_digest).unwrap(), CommitOutcome::CompareFailed);
        assert_eq!(db.commit(by_version).unwrap(), CommitOutcome::CompareFailed);
        assert!(selected(&pinned)
            .semantic_version(&v.id, v.version)
            .unwrap()
            .is_none());

        let latest = db.read_view().unwrap();
        let mut state = selected(&latest);
        assert_eq!(
            state.semantic_version(&v.id, v.version).unwrap().as_deref(),
            Some(&v)
        );
        assert_eq!(
            state
                .semantic_digest(&v.id, &v.definition_sha256, None)
                .unwrap(),
            Some(v.digest_index())
        );
        assert_eq!(state.raw.len(), 2);
        assert!(state
            .semantic_version(&v.id, same_digest.version)
            .unwrap()
            .is_none());
        assert!(state
            .semantic_digest(&v.id, &same_version.definition_sha256, None)
            .unwrap()
            .is_none());
        let mut foreign = selected(&latest);
        foreign.generation = 3;
        assert!(foreign
            .semantic_version(&v.id, v.version)
            .unwrap()
            .is_none());
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn concurrent_republication_loses_on_changed_epoch_and_does_not_mix_pinned_inputs() {
    let (root, db, limits) = source_test_db("semantic-publish");
    let v = semantic_version();
    {
        let mut seed = AtomicBatch::new(limits);
        create(&mut selected(&db.read_view().unwrap()), &v, &mut seed);
        assert_eq!(db.commit(seed).unwrap(), CommitOutcome::Applied);
        for epoch in [None, Some(1)] {
            let pinned = db.read_view().unwrap();
            let publish_batch = || {
                let mut batch = AtomicBatch::new(limits);
                let mut state = selected(&pinned);
                publish(&mut state, &v, epoch, &mut batch);
                assert_eq!(state.raw.len(), 3);
                batch
            };
            let accepted = publish_batch();
            let stale = publish_batch();
            assert_eq!(db.commit(accepted).unwrap(), CommitOutcome::Applied);
            assert_eq!(db.commit(stale).unwrap(), CommitOutcome::CompareFailed);
            assert_eq!(
                selected(&pinned)
                    .semantic_publication(&v.id)
                    .unwrap()
                    .map(|p| p.epoch),
                epoch
            );
            let now = db.read_view().unwrap();
            let mut current = selected(&now);
            let head = current.semantic_publication(&v.id).unwrap().unwrap();
            assert_eq!(head.epoch, epoch.unwrap_or(0) + 1);
            assert_eq!(head.active_version, v.version);
            assert_eq!(current.raw.len(), 3);
        }
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn publication_joins_exact_prior_version_and_digest_under_record_and_byte_limits() {
    let (root, db, limits) = source_test_db("semantic-limits");
    let v = semantic_version();
    let mut seed = AtomicBatch::new(limits);
    create(&mut selected(&db.read_view().unwrap()), &v, &mut seed);
    assert_eq!(db.commit(seed).unwrap(), CommitOutcome::Applied);
    let mut publish_first = AtomicBatch::new(limits);
    publish(
        &mut selected(&db.read_view().unwrap()),
        &v,
        None,
        &mut publish_first,
    );
    assert_eq!(db.commit(publish_first).unwrap(), CommitOutcome::Applied);
    {
        let pinned = db.read_view().unwrap();
        let mut exact = selected(&pinned);
        let head = exact.semantic_publication(&v.id).unwrap().unwrap();
        for (records, bytes) in [(2, exact.bytes), (3, exact.bytes - 1)] {
            let mut bounded = selected(&pinned);
            bounded.max_records = records;
            bounded.max_bytes = bytes;
            assert!(bounded.semantic_publication(&v.id).unwrap().is_none());
            assert!(bounded.exhausted);
        }
        let mut exact_limit = selected(&pinned);
        exact_limit.max_records = 3;
        exact_limit.max_bytes = exact.bytes;
        assert_eq!(
            exact_limit.semantic_publication(&v.id).unwrap(),
            Some(head.clone())
        );
        assert!(!exact_limit.exhausted);

        let mut stale = AtomicBatch::new(limits);
        publish(&mut selected(&pinned), &v, Some(1), &mut stale);
        let mut damage = AtomicBatch::new(limits);
        write(&mut damage, SemanticCell::Digest(v.digest_index()), 7);
        assert_eq!(db.commit(damage).unwrap(), CommitOutcome::Applied);
        assert_eq!(db.commit(stale).unwrap(), CommitOutcome::CompareFailed);
        let changed = db.read_view().unwrap();
        assert!(selected(&changed)
            .semantic_digest(&v.id, &v.definition_sha256, None)
            .is_err());
        assert!(selected(&changed).semantic_publication(&v.id).is_err());
        assert_eq!(
            selected(&pinned).semantic_publication(&v.id).unwrap(),
            Some(head)
        );
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn selected_read_rejects_foreign_missing_invalid_and_future_rows() {
    let (root, db, limits) = source_test_db("semantic-corrupt");
    let v = semantic_version();
    let key = semantic_version_key(2, &v.id, v.version).unwrap();
    let mut foreign = v.clone();
    foreign.id.schema = "other".into();
    let mut invalid = v.clone();
    invalid.validation = SemanticValidation::Invalid("invalid definition".into());
    let head = SemanticPublication {
        id: v.id.clone(),
        active_version: v.version,
        epoch: 1,
        publisher: v.owner.clone(),
        published_at: v.created_at,
    };
    for (candidate, revision) in [
        (None, 6),
        (Some(foreign), 6),
        (Some(invalid), 6),
        (Some(v.clone()), 11),
        (Some(v.clone()), 7),
    ] {
        let mut seed = AtomicBatch::new(limits);
        if let Some(candidate) = candidate {
            seed.put(
                Family::State,
                &key,
                &SemanticCell::Version(Box::new(candidate))
                    .encode(revision)
                    .unwrap(),
            )
            .unwrap();
        }
        write(&mut seed, SemanticCell::Digest(v.digest_index()), revision);
        write(&mut seed, SemanticCell::Publication(head.clone()), 7);
        assert_eq!(db.commit(seed).unwrap(), CommitOutcome::Applied);
        let pinned = db.read_view().unwrap();
        assert!(selected(&pinned).semantic_publication(&v.id).is_err());
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn logical_batch_preserves_missing_slots_shares_hits_and_rejects_partial_results() {
    let (root, db, bounds) = source_test_db("semantic-aligned-batch");
    let mut batch = AtomicBatch::new(bounds);
    let v = semantic_version();
    let digest = SemanticCell::Digest(v.digest_index());
    let key = digest.key(2).unwrap();
    let missing = semantic_publication_key(2, &v.id).unwrap();
    write(&mut batch, digest, 6);
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    {
        let pinned = db.read_view().unwrap();
        let mut cut = selected(&pinned);
        let keys = vec![missing.clone(), key.clone(), key.clone(), missing];
        let hits = cut
            .table_index_batch::<SemanticCell, _>(
                keys.iter().cloned().map(|key| ((), key)).collect(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(hits.len(), 4);
        assert!(hits[0].1.is_none() && hits[3].1.is_none());
        assert!(std::rc::Rc::ptr_eq(
            hits[1].1.as_ref().unwrap(),
            hits[2].1.as_ref().unwrap()
        ));
        assert_eq!(cut.raw.len(), 2);
        let charged = cut.bytes;
        assert!(cut
            .table_index_batch::<SemanticCell, _>(vec![
                ((), key);
                crate::source::SOURCE_PAGE_RECORDS + 1
            ])
            .is_err());
        assert_eq!(cut.bytes, charged);
        let mut constrained = selected(&pinned);
        constrained.max_bytes = charged - 1;
        assert!(constrained
            .table_index_batch::<SemanticCell, _>(keys.into_iter().map(|key| ((), key)).collect())
            .unwrap()
            .is_none());
        assert!(constrained.exhausted);
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn indexed_batch_keeps_each_business_row_and_exact_read_cost_after_reopen() {
    let name = "semantic-indexed-batch-reopen";
    let (root, db, bounds) = source_test_db(name);
    let v = semantic_version();
    let mut seed = AtomicBatch::new(bounds);
    {
        let pinned = db.read_view().unwrap();
        create(&mut selected(&pinned), &v, &mut seed);
    }
    assert_eq!(db.commit(seed).unwrap(), CommitOutcome::Applied);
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
        let digest_key = semantic_digest_key(2, &v.id, &v.definition_sha256).unwrap();
        let primary_key = semantic_version_key(2, &v.id, v.version).unwrap();
        let missing = semantic_publication_key(2, &v.id).unwrap();
        let keys = vec![
            missing.clone(),
            digest_key.clone(),
            primary_key,
            digest_key.clone(),
            missing,
        ];
        let requests = || {
            [9_u8, 7, 8, 6, 5]
                .into_iter()
                .zip(keys.iter().cloned())
                .collect::<Vec<_>>()
        };

        let mut baseline = selected(&pinned);
        let points = keys
            .iter()
            .map(|key| baseline.table_cell::<SemanticCell>(key.clone()).unwrap())
            .collect::<Vec<_>>();
        let mut indexed = selected(&pinned);
        let paired = indexed
            .table_index_batch::<SemanticCell, _>(requests())
            .unwrap()
            .unwrap();
        assert_eq!(
            paired.iter().map(|(row, _)| *row).collect::<Vec<_>>(),
            vec![9, 7, 8, 6, 5]
        );
        assert!(paired[0].1.is_none() && paired[4].1.is_none());
        assert!(std::rc::Rc::ptr_eq(
            paired[1].1.as_ref().unwrap(),
            paired[3].1.as_ref().unwrap()
        ));
        let Some((at, SemanticCell::Digest(digest))) = paired[1].1.as_deref() else {
            panic!("persisted digest index missing");
        };
        assert_eq!(*at, 6);
        digest.require_version(&v).unwrap();
        let Some((at, SemanticCell::Version(primary))) = paired[2].1.as_deref() else {
            panic!("persisted primary record missing");
        };
        assert_eq!(*at, 6);
        assert_eq!(primary.as_ref(), &v);
        assert_eq!(points.len(), paired.len());
        for (point, (_, hit)) in points.iter().zip(&paired) {
            assert_eq!(point.as_ref(), hit.as_deref());
        }
        assert_eq!(baseline.raw.len(), indexed.raw.len());
        assert_eq!(baseline.bytes, indexed.bytes);
        assert_eq!(indexed.raw.len(), 3);

        assert!(indexed
            .table_index_batch::<SemanticCell, _>(vec![
                (0_u8, digest_key);
                crate::source::SOURCE_PAGE_RECORDS + 1
            ])
            .is_err());
        assert_eq!(indexed.bytes, baseline.bytes);
        let mut constrained = selected(&pinned);
        constrained.max_bytes = baseline.bytes - 1;
        assert!(constrained
            .table_index_batch::<SemanticCell, _>(requests())
            .unwrap()
            .is_none());
        assert!(constrained.exhausted);
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn logical_plan_checks_whole_preimage_before_returning_index_deletes() {
    use crate::source::Change;
    let (root, db, bounds) = source_test_db("semantic-preimage");
    let v = semantic_version();
    let mut batch = AtomicBatch::new(bounds);
    for cell in v.records() {
        write(&mut batch, cell, 6);
    }
    let mut occupied = v.clone();
    occupied.id.view.push_str("_taken");
    write(&mut batch, SemanticCell::Digest(occupied.digest_index()), 8);
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    {
        let pinned = db.read_view().unwrap();
        let mut cut = selected(&pinned);
        assert!(cut
            .plan_row(Some(&v), Some(&occupied), 9)
            .unwrap()
            .is_none());
        assert!(cut.plan_row(Some(&v), None, 6).unwrap().is_none());
        let deletes = cut.plan_row(Some(&v), None, 9).unwrap().unwrap();
        assert_eq!(deletes.len(), 2);
        for expected in v.records() {
            let key = expected.key(2).unwrap();
            assert!(deletes
                .iter()
                .any(|c| matches!(c, Change::Delete(k) if k == &key)));
        }
        assert!(cut.semantic_version(&v.id, v.version).unwrap().is_some());
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
