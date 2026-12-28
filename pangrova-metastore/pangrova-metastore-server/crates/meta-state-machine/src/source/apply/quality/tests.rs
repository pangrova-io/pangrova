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

#[test]
fn concurrent_names_are_unique_per_tenant_and_stale_drop_cannot_delete_a_replacement() {
    let (root, db, limits) = source_test_db("quality-create-drop");
    let now = InstantValue {
        epoch_second: 4,
        nano: 0,
    };
    let binding = VerifiedTableRoot {
        catalog_revision: 1,
        root_sha256: [6; 32],
    };
    let propose = |request: &QualityIntent, at, records| {
        let pinned = db.read_view().unwrap();
        let mut selected = Selected::at_prior(
            &pinned,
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
        );
        let (changes, outcome) = plan(&mut selected, request, &binding, at, now)?;
        assert!(!selected.exhausted);
        assert_eq!(outcome.action, request.number());
        let mut batch = AtomicBatch::new(limits);
        selected.compare(&mut batch).unwrap();
        for change in changes {
            match change {
                Change::Put(k, v) => batch.put(Family::State, &k, &v).unwrap(),
                Change::Delete(k) => batch.delete(Family::State, &k).unwrap(),
            }
        }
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
