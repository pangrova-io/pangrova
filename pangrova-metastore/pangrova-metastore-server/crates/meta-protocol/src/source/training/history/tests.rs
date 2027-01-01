// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{
    command::InstantValue,
    source::{
        acl::TableIdentity,
        publication::{DdlExecutionOwner, SourceIdentity},
        training::{Control, Hold, LanceHold},
    },
};
use serde_json::json;

fn key() -> Key {
    Key { tenant: "team".into(), catalog: "lab".into(), schema: "metrics".into(), dataset: "daily".into(), version: 1 }
}

#[test]
fn authenticated_request_is_specific_to_dataset_version_and_operation() {
    let k = key();
    let digest = "3ffa27d72be3d7c736e8e2d56497ea636adf73287514c219c42b914949662f89";
    assert_eq!(original_owner(&k).unwrap(), format!("training-dataset:{digest}:generation:0:attempt:dataset-v1"));
    for (op, expected) in [
        (Purpose::Enroll, "0a4aef21b17f4ba6f4bee0a895cf5d23d5013e4d3518f43f49df96723cf25cec"),
        (Purpose::Stage, "5e90976e3860e8ee258d43414b337d42f288df44237501bc97e04b37b6b20acc"),
        (Purpose::Successor, "733847a0ebc0f6320dcd8abeee098ce6b23233e420e5de1dc64bd1b84acb95cf"),
        (Purpose::Merge, "e29ae4cf8661e99719d499f6d18f5cb87e9aa11329142561de6eae1ef339ab0e"),
    ] {
        let manifest = if op == Purpose::Enroll { [0;32] } else { [0x42;32] };
        let raw = op.fingerprint(&k, &manifest);
        assert_eq!(hex(&raw), expected);
        assert_eq!(Purpose::original(&k, &manifest, raw), Some(op));
        assert_eq!(Purpose::original(&Key { version: 2, ..key() }, &manifest, raw), None);
        assert_eq!(Purpose::original(&k, &[3;32], raw), None);
    }
    let blank = [0;32];
    assert_eq!(Purpose::original(&k, &blank, Purpose::Merge.fingerprint(&k, &blank)), None);
}

fn enrolled(version: u64) -> (Row, Selection) {
    let id = "aaaaaaaa-bbbb-4ccc-8ddd-ffffffffffff";
    let q = Selection {
        source: SourceIdentity {
            table: TableIdentity {
                tenant: "team".into(), catalog: "lake".into(), schema: "db".into(), table: "events".into(),
            },
            table_id: id.into(), generation: 1, deployment_revision: 1, deployment_incarnation: "inc".into(),
            dataset_uri: format!("s3://bucket/wh/{id}.lance"), exact_storage_scope_sha256: [3;32],
        },
        owner: DdlExecutionOwner {
            execution_id: "read".into(), owner_id: "coordinator".into(), owner_incarnation: "original".into(),
            coordinator_enrollment_revision: 1, coordinator_certificate_sha256: [4;32], fence: 2,
        },
        dataset: key(), dataset_manifest: [0x42;32], pin: original_owner(&key()).unwrap(),
        acceptance:[9;32], revision:1, principal:"alice".into(), schema:[6;32], manifest:[10;32],
        membership:[11;32], checkpoint:[2;16], ordinal:1, fingerprint:[12;32],
        stream:"orders".into(), source_provider:"kafka".into(), source_incarnation:"original".into(),
    };
    let name = "lake.db.events";
    let source = Source {
        id:name.into(), snapshot:version.to_string(), format:"LANCE".into(), uuid:id.into(),
        location:q.source.dataset_uri.clone(), schema_fingerprint:hex(&q.schema),
    };
    let member = DocumentHold {
        catalog_sha256:hex(&[3;32]), owner:q.pin.clone(), source,
        read_identity:format!("lance-v1:{}:{}",hex(&q.membership),hex(&q.manifest)),
    };
    let plan = json!({"source_event_history":{
        "sourceId": name, "exactScopeSha256": hex(&q.source.exact_storage_scope_sha256),
        "base":{"version":version,"membershipId":hex(&q.membership),"manifestSha256":hex(&q.manifest),"schemaSha256":hex(&q.schema)},
        "commitFingerprint":hex(&q.fingerprint), "stream":"orders",
        "checkpoint":"stream:02020202-0202-0202-0202-020202020202",
        "source":{"provider":"kafka","incarnation":"original"}
    }}).to_string();
    let k = json!({"tenantId":"team","catalogName":"lab","schemaName":"metrics","datasetName":"daily"});
    let document = json!({
        "logical":{"id":k,"version":1,"ownerPrincipal":"alice","sourceSnapshots":{"lake.db.events":version.to_string()},
            "definitionJson":plan,"definitionSha256":hex(&sha256(plan.as_bytes()))},
        "definition":{"key":{"id":k,"version":1},"pinOwner":q.pin,"source":member.source,"strategy":"SNAPSHOT",
            "sourceCatalogSha256":member.catalog_sha256,"privateSingletonQualification":false,"publicSourceVector":false},
        "holds":[member]
    });
    let records = json!({"phase":"SNAPSHOT","claims":{},"released":[],
        "snapshot":{"manifestSha256":hex(&q.dataset_manifest),"sourceReadIdentity":member.read_identity,
            "publishedAt":"2026-12-21T12:34:56Z"}});
    let row = Row {
        id: key(), principal:q.principal.clone(), expires:InstantValue{epoch_second:2_000_000_000,nano:0},
        intent:vec![1], document:serde_json::to_vec(&document).unwrap(),
        holds:vec![Hold {
            source:name.into(), phase:3, identity:sha256(&serde_json::to_vec(&member).unwrap()),
            paimon:None, ordinary:None, iceberg:None,
            lance:Some(LanceHold {co_located:false,owner:q.pin.clone(),physical_id:id.into(),snapshot:version,membership:q.membership,
                manifest:q.manifest,schema:q.schema}),
        }],
        control:Control {stage:1,records:serde_json::to_vec(&records).unwrap(),..Control::default()},
    };
    (row,q)
}

#[test]
fn enrollment_is_not_a_readable_release_and_replacements_never_inherit_the_pin() {
    let (mut row, q) = enrolled(2);
    assert!(is_history(&row));
    assert_eq!(published_manifest(&row), Some(q.dataset_manifest));
    assert!(retains(&row, &q, Purpose::Merge));
    for other in [
        Selection { pin:"other".into(), ..q.clone() },
        Selection { dataset_manifest:[0;32], ..q.clone() },
        Selection { principal:"other".into(), ..q.clone() },
        Selection { source_incarnation:"new".into(), ..q.clone() },
        Selection { checkpoint:[5;16], ..q.clone() },
        Selection { membership:[9;32], ..q.clone() },
        Selection { fingerprint:[7;32], ..q.clone() },
    ] { assert!(!retains(&row, &other, Purpose::Merge)); }
    row.holds[0].phase = 2;
    assert!(!retains(&row, &q, Purpose::Stage));
    row.holds[0].phase = 3;
    row.control.stage = 0;
    assert_eq!(published_manifest(&row), None);
    row.control.records.clear();
    let enroll = Selection {dataset_manifest:[0;32], ..q.clone()};
    assert!(retains(&row, &enroll, Purpose::Enroll));
    assert!(!retains(&row, &q, Purpose::Merge));
    assert!(!retains(&row, &enroll, Purpose::Stage));
    row.holds[0].identity[0] ^= 1;
    assert!(!retains(&row, &enroll, Purpose::Enroll));
}

#[test]
fn a_merged_base_allows_its_own_stage_but_not_a_second_merge_or_version_alias() {
    let (mut row, q) = enrolled(3);
    assert!(retains(&row, &q, Purpose::Stage));
    assert!(!retains(&row, &q, Purpose::Merge));
    let (v2, _) = enrolled(2);
    let (other, _) = enrolled(4);
    assert!(!retains(&other, &q, Purpose::Stage));

    use crate::object::{ImmutableObjectRef, ObjectProvider};
    let object = |key: &str, digest| ImmutableObjectRef {
        object_key: q.source.source_object_key(key).unwrap(),
        provider: ObjectProvider::S3,
        version_id: "original".into(),
        scope_sha256: q.source.exact_storage_scope_sha256,
        content_sha256: digest,
        size_bytes: 128,
    };
    let mut head = crate::source::event::Head {
        source: q.source.clone(),
        store_incarnation: "store".into(),
        membership: q.membership,
        schema: q.schema,
        manifest: object(&format!("_pangrova/prepared/{}.manifest", hex(&q.membership)), q.manifest),
        transaction: object("_transactions/2-12345678-1234-5678-9abc-def123456789.txn", [7; 32]),
        rows: 1,
        data: Some(object("data/original.lance", [8; 32])),
    };
    assert!(matches_base(&row, &head, q.dataset_manifest, Purpose::Stage));
    assert!(!matches_base(&v2, &head, q.dataset_manifest, Purpose::Stage));
    head.manifest.content_sha256 = [42; 32];
    assert!(!matches_base(&row, &head, q.dataset_manifest, Purpose::Stage));
    row.holds[0].lance.as_mut().unwrap().snapshot = 2;
    assert!(!retains(&row, &q, Purpose::Stage));
}
