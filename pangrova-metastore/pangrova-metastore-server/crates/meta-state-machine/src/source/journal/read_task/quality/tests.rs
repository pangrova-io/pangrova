// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::tests::{execution_anchor, source_test_db};
use meta_protocol::{execution::owner::CoordinatorWork, storage::PersistedMembership};
use meta_storage::CommitOutcome;

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}
fn active() -> AnchorState {
    let mut anchor = execution_anchor(at(20));
    anchor.query_tenant = Some("tenant".into());
    anchor.coordinator_work = Some(CoordinatorWork {
        token: 3,
        domain_id: "12345678-1234-4234-9234-123456789abc".into(),
        incarnation_id: "inc".into(),
        exited: false,
    });
    anchor
}

#[test]
fn only_original_fenced_parent_work_can_lend_its_charge() {
    let parent = active();
    assert!(live_work(&parent, "tenant", at(5)));
    assert!(!live_work(&parent, "other", at(5)));
    assert!(!live_work(&parent, "tenant", at(20)));
    assert!(!live_work(&parent, "tenant", at(0)));
    for mutation in 0..7 {
        let mut stale = parent.clone();
        match mutation {
            0 => stale.retired = true,
            1 => stale.recovery_drain_state = 1,
            2 => stale.coordinator_work.as_mut().unwrap().exited = true,
            3 => stale.anchor.fencing_token += 1,
            4 => stale.anchor.owner_incarnation = "replacement".into(),
            5 => stale.quality_parent = Some(("nested".into(), 2)),
            _ => stale.coordinator_work = None,
        }
        assert!(!live_work(&stale, "tenant", at(5)));
    }
}

#[test]
fn both_directions_renewal_and_single_tenant_charge_share_one_read_budget() {
    let (root, db, limits) = source_test_db("quality-borrowed-input");
    let parent = active();
    let mut child = execution_anchor(at(14));
    child.anchor.execution_id = "child".into();
    child.anchor.fencing_token = 4;
    child.query_tenant = parent.query_tenant.clone();
    child.quality_parent = Some(("query".into(), 3));
    let reverse = QualityChild::for_anchor(&child).unwrap();
    let charge = QuerySlot::for_anchor(&parent).unwrap();
    let child_charge = QuerySlot {
        tenant_id: "tenant".into(),
        execution_id: "child".into(),
    };
    let mut batch = AtomicBatch::new(limits);
    batch
        .put(
            Family::State,
            &state::authoritative_anchor_key(1, "child").unwrap(),
            &child.encode(8).unwrap(),
        )
        .unwrap();
    let identity = state::OwnerIndex {
        token: 4,
        version: child.version,
    };
    batch
        .put(
            Family::Auxiliary,
            &state::authoritative_owner_index_key(1, "owner", "inc", "child").unwrap(),
            &identity.encode(8).unwrap(),
        )
        .unwrap();
    batch
        .put(
            Family::Auxiliary,
            &charge.key(1).unwrap(),
            &charge.encode(2).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    let observe = |anchor: &AnchorState, token, instant, records| {
        let view = db.read_view().unwrap();
        let mut selected = Selected::at_prior(
            &view,
            1,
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
                max_anchors: 8,
                max_receipt_bytes: 65536,
                scan_records: records,
                scan_bytes: 1024 * 1024,
            },
        );
        let result = borrowed(&mut selected, anchor, "child", token, at(instant)).unwrap();
        if result.is_some() {
            assert_eq!(selected.raw.len(), 5);
            assert!(!selected.exhausted);
        }
        result.map(|child| child.anchor.expires_at)
    };
    assert_eq!(observe(&parent, 4, 10, 5), None);
    let mut batch = AtomicBatch::new(limits);
    batch
        .put(
            Family::Auxiliary,
            &reverse.key(1).unwrap(),
            &reverse.encode(5).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert_eq!(observe(&parent, 4, 10, 5), Some(at(14)));
    assert_eq!(observe(&parent, 4, 10, 4), None);
    assert_eq!(observe(&parent, 5, 10, 5), None);
    assert_eq!(observe(&parent, 4, 14, 5), None);
    for change in 0..3 {
        let mut other = parent.clone();
        match change {
            0 => other.anchor.fencing_token += 1,
            1 => other.anchor.owner_incarnation = "replacement".into(),
            _ => other.query_tenant = Some("other".into()),
        }
        assert_eq!(observe(&other, 4, 10, 5), None);
    }
    let mut batch = AtomicBatch::new(limits);
    batch
        .put(
            Family::Auxiliary,
            &child_charge.key(1).unwrap(),
            &child_charge.encode(5).unwrap(),
        )
        .unwrap();
    assert_eq!(db.commit(batch).unwrap(), CommitOutcome::Applied);
    assert_eq!(observe(&parent, 4, 10, 5), None);
    drop(db);
    std::fs::remove_dir_all(root).unwrap();
}
