// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::source::{publication::validate_source_relative_record, quality::QualitySeverity};

fn rule() -> QualityRule {
    QualityRule {
        owner: QualityOwner {
            lance: None,
            paimon: None,
            rule_id: 27,
            tenant: "tenant".into(),
            catalog: "lake".into(),
            catalog_incarnation: "v1".into(),
            catalog_revision: 3,
            table_uuid: [7; 16],
            root_sha256: [9; 32],
        },
        principal: "alex".into(),
        definition: QualityDefinition {
            name: "质量".into(),
            expression: "id IS NOT NULL".into(),
            severity: QualitySeverity::Error,
            message: Some("invalid".into()),
            schedule: Some("0 * * * *".into()),
        },
        created_at: InstantValue {
            epoch_second: 1,
            nano: 1000,
        },
    }
}

#[test]
fn rule_and_ordered_indexes_are_exactly_bound_to_one_create_revision() {
    let v = rule();
    let live = QualityCell::Rule(Box::new(v.clone()));
    let [name, owned] = v.indexes();
    let head = QualityCell::Table(QualityTableRevision {
        tenant: v.owner.tenant.clone(),
        table_uuid: v.owner.table_uuid,
        rule_id: v.owner.rule_id,
    });
    let retired = QualityCell::Retired(v.owner.clone());
    for (cell, at) in [
        (&live, 27),
        (&name, 27),
        (&owned, 27),
        (&head, 27),
        (&retired, 29),
    ] {
        let raw = cell.encode(at).unwrap();
        assert_eq!(QualityCell::decode(&raw).unwrap(), (at, cell.clone()));
        let key = cell.key(3).unwrap();
        let relative = &key[9..];
        assert!(validate_source_relative_record(false, relative, &raw).is_ok());
        assert!(validate_source_relative_record(true, relative, &raw).is_err());
        assert!(
            validate_source_relative_record(false, &relative[..relative.len() - 1], &raw).is_err()
        );
        assert!(QualityCell::decode(&raw[..raw.len() - 1]).is_err());
    }
    for cell in [&live, &name, &owned] {
        assert!(cell.encode(28).is_err());
    }
    assert!(retired.encode(27).is_err());
    assert!(head.encode(26).is_err());
    let mut peer = v.clone();
    peer.principal = "alex2".into();
    let [other_name, other_owned] = peer.indexes();
    assert_eq!(name.key(2), other_name.key(2));
    assert_ne!(owned.key(2), other_owned.key(2));
    assert!(quality_rule_key(1, 255).unwrap() < quality_rule_key(1, 256).unwrap());
    assert!(quality_rule_key(1, 0).is_err());
    assert!(quality_rule_key(1, i64::MAX as u64 + 1).is_err());
    let key = |name| quality_name_key(1, "tenant", [7; 16], name).unwrap();
    assert!(key("aa") < key("z") && key("z") < key("雪"));
    assert_ne!(
        key("aa"),
        quality_name_key(1, "tenant2", [7; 16], "aa").unwrap()
    );
}

#[test]
fn definition_caps_preserve_utf16_and_original_clock_precision() {
    let mut v = rule();
    let encoded = |r: &QualityRule| QualityCell::Rule(Box::new(r.clone())).encode(27);
    v.definition.name = "雪".repeat(512);
    v.definition.expression = "x".repeat(4096);
    v.definition.message = Some("雪".repeat(1024));
    v.definition.schedule = Some("雪".repeat(128));
    assert!(encoded(&v).is_ok());
    v.definition.name = "😀".repeat(257);
    assert!(encoded(&v).is_err());
    v.definition.name = "ok".into();
    v.definition.expression.push('x');
    assert!(encoded(&v).is_err());
    v.definition.expression = "ok".into();
    v.created_at.nano = 1;
    assert!(encoded(&v).is_err());
    v.created_at.nano = 0;
    v.owner.table_uuid = [0; 16];
    assert!(encoded(&v).is_err());
}


#[test]
fn paimon_rule_ownership_round_trips_with_original_managed_identity() {
    use crate::source::acl::TableIdentity;
    let mut v = rule();
    let mut source = ManagedFormatIdentity {
        table: TableIdentity {
            tenant: v.owner.tenant.clone(), catalog: v.owner.catalog.clone(),
            schema: "default".into(), table: "scores".into(),
        },
        deployment_incarnation: v.owner.catalog_incarnation.clone(),
        deployment_revision: v.owner.catalog_revision,
        table_uuid: v.owner.table_uuid,
        table_root: "s3://lake-bucket/warehouse/quality-scores".into(),
        storage_namespace_sha256: [4; 32],
        native_catalog_namespace_id: b"original-namespace".to_vec(),
    };
    v.definition.schedule = None;
    v.owner.root_sha256 = source.stable_identity(ManagedFormat::Paimon).unwrap();
    v.owner.paimon = Some(Box::new(source.clone()));
    for (at, cell) in [(27, QualityCell::Rule(Box::new(v.clone()))), (29, QualityCell::Retired(v.owner.clone()))] {
        let bytes = cell.encode(at).unwrap();
        assert_eq!(QualityCell::decode(&bytes).unwrap(), (at, cell.clone()));
        assert!(validate_source_relative_record(false, &cell.key(3).unwrap()[9..], &bytes).is_ok());
    }
    source.storage_namespace_sha256 = [5; 32];
    v.owner.paimon = Some(Box::new(source));
    assert!(QualityCell::Rule(Box::new(v)).encode(27).is_err());
}
