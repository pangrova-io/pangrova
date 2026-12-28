// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{table::LogicalRow, tests::source_test_db};
use meta_protocol::storage::PersistedMembership;
use meta_storage::CommitOutcome;

fn fixture() -> (QualityScope, VerifiedTableRoot, InstantValue) {
    let scope = QualityScope {
        target: QualityTarget {
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "d1".into(),
            schema: "raw".into(),
            table: "events".into(),
            table_uuid: [7; 16],
        },
        principal: "alex".into(),
        authorization_revision: 1,
        catalog_revision: 2,
    };
    let table = VerifiedTableRoot {
        catalog_revision: 2,
        root_sha256: [8; 32],
    };
    let now = InstantValue {
        epoch_second: 11,
        nano: 0,
    };
    (scope, table, now)
}

fn definition(
    t: &QualityTarget,
    table: &VerifiedTableRoot,
    now: InstantValue,
    id: u64,
    name: &str,
    principal: &str,
) -> QualityRule {
    QualityRule {
        owner: QualityOwner {
            rule_id: id,
            tenant: t.tenant.clone(),
            catalog: t.catalog.clone(),
            catalog_incarnation: t.catalog_incarnation.clone(),
            catalog_revision: 2,
            table_uuid: t.table_uuid,
            root_sha256: table.root_sha256,
        },
        principal: principal.into(),
        definition: QualityDefinition {
            name: name.into(),
            expression: "id>0".into(),
            severity: QualitySeverity::Error,
            message: None,
            schedule: None,
        },
        created_at: now,
    }
}

fn cut<'a, 'b>(pinned: &'a ReadView<'b>, index: u64, records: usize) -> Selected<'a, 'b> {
    Selected::at_prior(
        pinned,
        2,
        PersistedLogId {
            term: 1,
            node_id: 1,
            index,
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

#[test]
fn caller_page_checks_name_order_cursor_ownership_revision_and_complete_final_preimages() {
    let (path, db, bounds) = source_test_db("quality-pages");
    let (scope, table, now) = fixture();
    let t = &scope.target;
    let mut batch = AtomicBatch::new(bounds);
    let mut put = |cell: QualityCell, at: u64| {
        batch
            .put(
                Family::State,
                &cell.key(2).unwrap(),
                &cell.encode(at).unwrap(),
            )
            .unwrap()
    };
    for (id, name, principal) in [
        (3, "z", "alex"),
        (4, "aa", "alex"),
        (5, "a", "alexander"),
        (6, "雪", "alex"),
    ] {
        let rule = definition(t, &table, now, id, name, principal);
        for cell in rule.records() {
            put(cell, id)
        }
    }
    put(
        QualityCell::Table(QualityTableRevision {
            tenant: t.tenant.clone(),
            table_uuid: t.table_uuid,
            rule_id: 6,
        }),
        6,
    );
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let read = |name: Option<&str>, revision, limit, records| {
        let pinned = db.read_view().unwrap();
        let mut selected = cut(&pinned, 10, records);
        let query = QualityPageQuery {
            exact_name: None,
            after_name: name.map(String::from),
            expected_rule_revision: revision,
            limit,
        };
        page(&mut selected, &scope, &table, &query, now)
    };
    let first = read(None, None, 2, 64).unwrap().unwrap();
    assert_eq!(first.rule_revision, 6);
    assert_eq!(
        first
            .rows
            .iter()
            .map(|r| r.owner.rule_id)
            .collect::<Vec<_>>(),
        vec![4, 3]
    );
    assert_eq!(first.next_name.as_deref(), Some("z"));
    let last = read(Some("z"), Some(6), 2, 64).unwrap().unwrap();
    assert_eq!(last.rows.len(), 1);
    assert_eq!(last.rows[0].owner.rule_id, 6);
    assert_eq!(last.next_name, None);
    assert!(read(Some("z"), Some(5), 2, 64).unwrap().is_none());
    assert!(read(Some("a"), Some(6), 2, 64).unwrap().is_none());
    assert!(read(Some("z"), Some(6), 2, 7).unwrap().is_none());
    let mut broken = AtomicBatch::new(bounds);
    broken
        .delete(
            Family::State,
            &quality_name_key(2, &t.tenant, t.table_uuid, "雪").unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(broken).unwrap(), CommitOutcome::Applied);
    assert!(read(None, None, 3, 64).is_err());
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}

fn exact(name: &str) -> QualityPageQuery {
    QualityPageQuery {
        exact_name: Some(name.into()),
        after_name: None,
        expected_rule_revision: None,
        limit: 1,
    }
}

#[test]
fn exact_rule_cannot_be_combined_with_a_cursor_or_another_cardinality() {
    let valid = exact("positive");
    valid.validate().unwrap();
    for invalid in [
        exact(" "),
        exact("*"),
        exact("a\0b"),
        exact(&"x".repeat(513)),
        QualityPageQuery {
            limit: 0,
            ..valid.clone()
        },
        QualityPageQuery {
            limit: 2,
            ..valid.clone()
        },
        QualityPageQuery {
            expected_rule_revision: Some(3),
            ..valid.clone()
        },
        QualityPageQuery {
            after_name: Some("other".into()),
            expected_rule_revision: Some(3),
            ..valid
        },
    ] {
        assert!(invalid.validate().is_err());
    }
}

#[test]
fn exact_lookup_touches_five_preimages_independent_of_roster_length_and_fails_closed() {
    let (path, db, bounds) = source_test_db("quality-point");
    let (scope, table, now) = fixture();
    let target = &scope.target;
    let mut prior_bytes = None;
    for n in 1..=100u64 {
        let id = n + 2;
        let name = format!("positive-{n:03}");
        let rule = definition(target, &table, now, id, &name, &scope.principal);
        let mut batch = AtomicBatch::new(bounds);
        for cell in rule
            .records()
            .into_iter()
            .chain([QualityCell::Table(QualityTableRevision {
                tenant: target.tenant.clone(),
                table_uuid: target.table_uuid,
                rule_id: id,
            })])
        {
            batch
                .put(
                    Family::State,
                    &cell.key(2).unwrap(),
                    &cell.encode(id).unwrap(),
                )
                .unwrap();
        }
        assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
        if !matches!(n, 1 | 10 | 100) {
            continue;
        }
        let view = db.read_view().unwrap();
        let mut selected = cut(&view, id, 5);
        let result = page(&mut selected, &scope, &table, &exact(&name), now)
            .unwrap()
            .unwrap();
        assert_eq!(result.rows, vec![rule.clone()]);
        assert_eq!(result.rule_revision, id);
        assert_eq!(result.next_name, None);
        assert_eq!(selected.raw.len(), 5);
        if let Some(bytes) = prior_bytes.replace(selected.bytes) {
            assert_eq!(selected.bytes, bytes)
        }
        let mut empty = cut(&view, id, 2);
        assert!(page(&mut empty, &scope, &table, &exact("positive"), now)
            .unwrap()
            .unwrap()
            .rows
            .is_empty());
        assert_eq!(empty.raw.len(), 2);
        let peer = QualityScope {
            principal: "alexander".into(),
            ..scope.clone()
        };
        assert!(
            page(&mut cut(&view, id, 2), &peer, &table, &exact(&name), now)
                .unwrap()
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(page(
            &mut cut(&view, id, 1),
            &scope,
            &table,
            &exact("missing"),
            now
        )
        .unwrap()
        .is_none());
        assert!(
            page(&mut cut(&view, id, 4), &scope, &table, &exact(&name), now)
                .unwrap()
                .is_none()
        );
        if n == 100 {
            let [_, owned] = rule.indexes();
            let mut broken = AtomicBatch::new(bounds);
            let forged = definition(target, &table, now, id - 1, &name, &scope.principal).indexes()
                [1]
            .clone();
            broken
                .put(
                    Family::State,
                    &owned.key(2).unwrap(),
                    &forged.encode(id - 1).unwrap(),
                )
                .unwrap();
            assert_eq!(db.commit(broken).unwrap(), CommitOutcome::Applied);
            let post = db.read_view().unwrap();
            assert!(page(&mut cut(&post, id, 16), &scope, &table, &exact(&name), now).is_err());
            assert_eq!(
                page(&mut cut(&view, id, 5), &scope, &table, &exact(&name), now)
                    .unwrap()
                    .unwrap(),
                result
            );
        }
    }
    drop(db);
    std::fs::remove_dir_all(path).unwrap();
}
