use super::*;
use crate::source::tests::{semantic_version, source_test_db};
use meta_protocol::{
    source::semantic::{SemanticCell, SemanticPublication},
    storage::PersistedMembership,
};
use meta_storage::CommitOutcome;

#[test]
fn bounded_status_scan_keeps_one_active_publication_across_pages_and_charges_each_original_once() {
    let (root, db, bounds) = source_test_db("semantic-status-pages");
    let mut batch = AtomicBatch::new(bounds);
    let mut put = |cell: SemanticCell, revision: u64| {
        batch
            .put(
                Family::State,
                &cell.key(2).unwrap(),
                &cell.encode(revision).unwrap(),
            )
            .unwrap()
    };
    let mut version = semantic_version();
    let count = SOURCE_PAGE_RECORDS + 2;
    for ordinal in 1..=count {
        let body = format!(
            r#"{{"logicalTables":[{{"source":"lake.sales.orders"}}],"revision":{ordinal}}}"#
        );
        let digest = meta_common::digest::sha256(body.as_bytes());
        version.definition_sha256 = digest;
        version.definition.content_sha256 = digest;
        version.definition.size_bytes = body.len() as i64;
        version.definition.version_id = format!("v{ordinal}");
        version.version = ordinal as u64;
        put(SemanticCell::Version(Box::new(version.clone())), 6);
        put(SemanticCell::Digest(version.digest_index()), 6);
    }
    put(
        SemanticCell::Publication(SemanticPublication {
            id: version.id.clone(),
            active_version: 1,
            epoch: 2,
            publisher: version.owner.clone(),
            published_at: version.created_at,
        }),
        8,
    );
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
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
        let run = |records, bytes, limit| {
            let mut selected = Selected::at_prior(
                &pinned,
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
            let result = statuses(&mut selected, "tenant", "lake", "sales", limit).unwrap();
            (result, selected.raw.len(), selected.bytes)
        };
        let capacity = 2 * count + 1;
        let (result, used, bytes) = run(capacity, 1_048_576, count);
        let SemanticResult::Statuses(rows) = &result else {
            panic!("full page required")
        };
        assert_eq!(used, capacity);
        assert_eq!(rows.len(), count);
        assert_eq!(rows[0].version, count as u64);
        assert_eq!(rows.last().unwrap().version, 1);
        assert!(rows
            .iter()
            .all(|r| r.active_version == Some(1) && r.publication_epoch == 2));
        assert_eq!(run(capacity, bytes, count).0, result);
        assert_eq!(run(capacity - 1, bytes, count).0, SemanticResult::TooMany);
        assert_eq!(run(capacity, bytes - 1, count).0, SemanticResult::TooMany);
        assert_eq!(run(capacity, bytes, count - 1).0, SemanticResult::TooMany);
    }
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
