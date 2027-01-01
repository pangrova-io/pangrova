// SPDX-License-Identifier: Apache-2.0
use super::*;
use meta_protocol::{
    coordinator::{CoordinatorFence, CoordinatorIdentity},
    source::quality::{
        QualityDefinition, QualityOwner, QualityRule, QualityScheduledRule, QualitySeverity,
        QualityTarget, MAX_SCHEDULE_PAGE,
    },
};
use tonic::Code;

fn at(epoch_second: i64) -> InstantValue {
    InstantValue {
        epoch_second,
        nano: 0,
    }
}

fn request() -> wire::ReadScheduledQualityRulesRequest {
    wire::ReadScheduledQualityRulesRequest {
        route: Some(wire_route(MetaScopeRoute {
            cluster_incarnation: b"cluster".to_vec(),
            group_id: b"root".to_vec(),
            scope_id: SECURITY_SOURCE_PUBLICATION_SCOPE.to_vec(),
            owner_epoch: 2,
            directory_revision: 3,
            authority_epoch: 4,
        })),
        holder: Some(wire_coordinator_fence(CoordinatorFence {
            identity: CoordinatorIdentity {
                coordinator_id: "coordinator".into(),
                incarnation: "original".into(),
            },
            generation: 1,
            token: 11,
        })),
        epoch: Some(14),
        after: Some(0),
        through: None,
        limit: Some(0),
        absolute_deadline: Some(wire_time(at(20))),
    }
}

#[test]
fn explicit_zero_watermark_does_not_accept_missing_fields_or_a_foreign_scope() {
    let original = request();
    let (_, deadline, query) = decode(original.clone()).unwrap();
    assert_eq!(deadline, at(20));
    assert_eq!(query.through, None);
    assert_eq!(query.holder.token, 11);
    assert_eq!(query.epoch, 14);
    for index in 0..15 {
        let mut bad = original.clone();
        match index {
            0 => bad.route = None,
            1 => bad.route.as_mut().unwrap().scope_id = b"other".to_vec(),
            2 => bad.holder = None,
            3 => bad.holder.as_mut().unwrap().identity = None,
            4 => bad.holder.as_mut().unwrap().generation = None,
            5 => bad.holder.as_mut().unwrap().token = None,
            6 => bad.holder.as_mut().unwrap().token = Some(0),
            7 => bad.epoch = None,
            8 => bad.epoch = Some(-1),
            9 => bad.after = None,
            10 => bad.limit = None,
            11 => bad.absolute_deadline = None,
            12 => bad.through = Some(17),
            13 => bad.limit = Some(1),
            _ => bad.after = Some(1),
        }
        assert_eq!(decode(bad).unwrap_err().code(), Code::InvalidArgument);
    }
    let interval = wire::ReadScheduledQualityRulesRequest {
        after: Some(9),
        through: Some(15),
        limit: Some(MAX_SCHEDULE_PAGE),
        ..original
    };
    decode(interval.clone()).unwrap();
    assert!(decode(wire::ReadScheduledQualityRulesRequest {
        limit: Some(MAX_SCHEDULE_PAGE + 1),
        ..interval
    })
    .is_err());
}

fn page() -> QualityScheduleRead {
    let target = QualityTarget {
        tenant: "tenant".into(),
        catalog: "warehouse".into(),
        catalog_incarnation: "generation".into(),
        schema: "raw".into(),
        table: "events".into(),
        table_uuid: [3; 16],
    };
    let rule = QualityRule {
        owner: QualityOwner {
            lance: None,
            paimon: None,
            rule_id: 17,
            tenant: target.tenant.clone(),
            catalog: target.catalog.clone(),
            catalog_incarnation: target.catalog_incarnation.clone(),
            catalog_revision: 6,
            table_uuid: target.table_uuid,
            root_sha256: [1; 32],
        },
        principal: "alice".into(),
        definition: QualityDefinition {
            name: "positive".into(),
            expression: "id>0".into(),
            severity: QualitySeverity::Error,
            message: None,
            schedule: Some("0 0 1 * * ?".into()),
        },
        created_at: at(9),
    };
    QualityScheduleRead {
        horizon: 19,
        last_visited: 19,
        observed_ids: vec![15, 17],
        rows: vec![QualityScheduledRule {
            target,
            catalog_revision: 8,
            rule,
        }],
        authorization_revision: 12,
        valid_through: at(13),
    }
}

#[test]
fn projection_binds_the_selected_holder_covers_sparse_ids_and_cannot_extend_authority() {
    let mut req = request();
    req.after = Some(14);
    req.through = Some(19);
    req.limit = Some(3);
    let (route, _, query) = decode(req.clone()).unwrap();
    let applied = PersistedLogId {
        term: 1,
        node_id: 1,
        index: 22,
    };
    let encode = |page| project(query.clone(), page, route.clone(), applied, at(10), at(13));
    let Some(Reply::Observation(value)) = encode(page()).unwrap().result else {
        panic!("expected page")
    };
    assert_eq!(value.holder, req.holder);
    assert_eq!(value.epoch, req.epoch);
    assert_eq!(value.after, req.after);
    assert_eq!(value.horizon, req.through);
    assert_eq!(value.last_visited, Some(19));
    assert_eq!(value.observation_expires_at, Some(wire_time(at(13))));
    assert_eq!(value.observed_ids, [15, 17]);
    assert_eq!(value.rows.len(), 1);
    assert_eq!(value.rows[0].principal, "alice");
    assert_eq!(value.rows[0].rule.as_ref().unwrap().rule_id, 17);
    assert_eq!(value.authorization_revision, Some(12));
    for index in 0..11 {
        let mut bad = page();
        match index {
            0 => bad.valid_through = at(12),
            1 => bad.observed_ids = vec![15, 15],
            2 => bad.observed_ids = vec![14, 17],
            3 => bad.observed_ids = vec![15, 20],
            4 => bad.observed_ids = vec![15],
            5 => bad.rows[0].target.tenant = "other".into(),
            6 => bad.rows[0].target.table_uuid = [5; 16],
            7 => bad.rows[0].rule.definition.schedule = None,
            8 => bad.rows[0].catalog_revision = 5,
            9 => bad.authorization_revision = 0,
            _ => bad.last_visited = 17,
        }
        assert_eq!(encode(bad).unwrap_err(), ReadFailure::Unavailable);
    }
}

#[test]
fn horizon_discloses_no_rows_or_implicit_cursor() {
    let req = request();
    let (route, _, query) = decode(req).unwrap();
    let mut cut = page();
    cut.observed_ids.clear();
    cut.rows.clear();
    cut.last_visited = 0;
    let applied = PersistedLogId {
        term: 1,
        node_id: 1,
        index: 19,
    };
    let encode = |page| project(query.clone(), page, route.clone(), applied, at(10), at(12));
    let Some(Reply::Observation(value)) = encode(cut.clone()).unwrap().result else {
        panic!("expected watermark")
    };
    assert_eq!(value.horizon, Some(19));
    assert_eq!(value.last_visited, Some(0));
    assert!(value.rows.is_empty() && value.observed_ids.is_empty());
    cut.observed_ids.push(15);
    assert_eq!(encode(cut).unwrap_err(), ReadFailure::Unavailable);
}
