// SPDX-License-Identifier: Apache-2.0
//! Exact Java DatasetSourceHold binding for ordinary native S3 Lance only.
use super::{Hold, Row, history};
use crate::source::publication::{SourceIdentity, hex};
use meta_common::digest::sha256;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Id {
    tenant_id: String, catalog_name: String, schema_name: String, dataset_name: String,
}

#[derive(Deserialize)]
struct Version { id: Id, version: u64 }

impl Version {
    fn matches(&self, row: &Row) -> bool {
        self.id.tenant_id == row.id.tenant && self.id.catalog_name == row.id.catalog
            && self.id.schema_name == row.id.schema && self.id.dataset_name == row.id.dataset
            && self.version == row.id.version
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Logical {
    #[serde(flatten)]
    key: Version,
    owner_principal: String,
    source_snapshots: BTreeMap<String, String>,
    definition_json: String,
    definition_sha256: String,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Source {
    id: String, snapshot: String, format: String, uuid: String, location: String, schema_fingerprint: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Member {
    source: Source, catalog_sha256: String, read_identity: String, owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    generated_iceberg: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ordinary_iceberg: Option<serde_json::Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Definition {
    key: Version, source: Source, pin_owner: String, strategy: String, source_catalog_sha256: String,
    private_singleton_qualification: bool, public_source_vector: bool,
}

#[derive(Deserialize)]
struct Document { logical: Logical, definition: Definition, holds: Vec<Member> }

fn child_owner(owner: &str, source: &str) -> String {
    let mut bytes = Vec::new();
    for field in ["dataset-source-owner-v1", owner, source] {
        bytes.extend((field.len() as u32).to_be_bytes());
        bytes.extend(field.as_bytes());
    }
    format!("training-dataset:{}:generation:0:attempt:dataset-v1", hex(&sha256(&bytes)))
}

/// This binds the immutable document and its actual member. Current ACL,
/// deployment and the original SDK receipt are selected by the state machine.
pub fn ordinary_lance_owner(row: &Row, hold: &Hold, source: &SourceIdentity) -> bool {
    let Some(lance) = &hold.lance else { return false };
    let Some(index) = row.holds.iter().position(|h| h == hold) else { return false };
    let Ok(Document { logical, definition, holds }) = serde_json::from_slice(&row.document) else { return false };
    let Some(primary) = holds.first() else { return false };
    let Some(member) = holds.get(index) else { return false };
    let Some(owner) = history::original_owner(&row.id) else { return false };
    let Ok(bytes) = serde_json::to_vec(member) else { return false };
    let Ok(plan) = serde_json::from_str::<serde_json::Value>(&logical.definition_json) else { return false };
    let table = &source.table;
    let expected = if index == 0 { owner.clone() } else { child_owner(&owner, &hold.source) };
    logical.key.matches(row) && definition.key.matches(row)
        && logical.owner_principal == row.principal && row.id.tenant == table.tenant
        && plan.is_object() && plan.get("source_event_history").is_none()
        && logical.definition_sha256 == hex(&sha256(logical.definition_json.as_bytes()))
        && matches!(definition.strategy.as_str(), "SNAPSHOT" | "MATERIALIZED") && !definition.private_singleton_qualification
        && (holds.len() == 1 || definition.public_source_vector)
        && definition.source == primary.source && definition.pin_owner == owner && primary.owner == owner
        && definition.source_catalog_sha256 == primary.catalog_sha256
        && holds.len() == row.holds.len() && logical.source_snapshots.len() == holds.len()
        && holds.iter().zip(&row.holds).all(|(m, h)| m.source.id == h.source
            && logical.source_snapshots.get(&h.source) == Some(&m.source.snapshot))
        && hold.source == format!("{}.{}.{}", table.catalog, table.schema, table.table)
        && hold.ordinary.is_none() && hold.iceberg.is_none() && hold.paimon.is_none()
        && member.generated_iceberg.is_none() && member.ordinary_iceberg.is_none()
        && member.owner == expected && lance.owner == expected && member.source.format == "LANCE"
        && member.source.snapshot == lance.snapshot.to_string() && member.source.uuid == lance.physical_id
        && member.source.uuid == source.table_id && member.source.location == source.dataset_uri
        && source.dataset_uri.starts_with("s3://") && member.source.schema_fingerprint == hex(&lance.schema)
        && member.read_identity == format!("lance-v1:{}:{}", hex(&lance.membership), hex(&lance.manifest))
        && sha256(&bytes) == hold.identity
}

/// Lookup key for recovery only. The caller must select the original
/// physical slot and validate the complete member via ordinary_lance_owner.
pub fn member_location(row: &Row, hold: &Hold) -> Option<String> {
    let index = row.holds.iter().position(|h| h == hold)?;
    let document: Document = serde_json::from_slice(&row.document).ok()?;
    let member = document.holds.get(index)?;
    (member.source.id == hold.source && member.source.format == "LANCE"
        && member.source.location.starts_with("s3://")
        && member.source.uuid == hold.lance.as_ref()?.physical_id)
        .then(|| member.source.location.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::InstantValue,
        source::{acl::TableIdentity, training::{Control, Key, LanceHold}},
    };
    use serde_json::json;

    fn candidate(strategy: &str) -> (Row, SourceIdentity) {
        let id = Key {
            tenant: "team".into(), catalog: "lab".into(), schema: "metrics".into(),
            dataset: "daily".into(), version: 1,
        };
        let owner = history::original_owner(&id).unwrap();
        let table = TableIdentity {
            tenant: id.tenant.clone(), catalog: "raw".into(), schema: "lab".into(), table: "files".into(),
        };
        let source = SourceIdentity {
            table, table_id: "physical-1".into(), dataset_uri: "s3://bucket/warehouse/files.lance".into(),
            generation: 1, deployment_incarnation: "release".into(), deployment_revision: 7,
            exact_storage_scope_sha256: [5; 32],
        };
        let name = "raw.lab.files";
        let member = Member {
            source: Source {
                id: name.into(), snapshot: "3".into(), format: "LANCE".into(),
                uuid: source.table_id.clone(), location: source.dataset_uri.clone(),
                schema_fingerprint: hex(&[3; 32]),
            },
            catalog_sha256: hex(&[4; 32]),
            read_identity: format!("lance-v1:{}:{}", hex(&[1; 32]), hex(&[2; 32])),
            owner: owner.clone(), generated_iceberg: None, ordinary_iceberg: None,
        };
        let hold = Hold {
            source: name.into(), identity: sha256(&serde_json::to_vec(&member).unwrap()), phase: 3,
            ordinary: None, paimon: None, iceberg: None,
            lance: Some(LanceHold {
                owner: owner.clone(), physical_id: source.table_id.clone(), snapshot: 3,
                membership: [1; 32], manifest: [2; 32], schema: [3; 32], co_located: true,
            }),
        };
        let key = json!({"tenantId":"team","catalogName":"lab","schemaName":"metrics","datasetName":"daily"});
        let doc = json!({
            "logical":{"id":key,"version":1,"ownerPrincipal":"alice","sourceSnapshots":{"raw.lab.files":"3"},
                "definitionJson":"{}","definitionSha256":hex(&sha256(b"{}"))},
            "definition":{"key":{"id":key,"version":1},"pinOwner":owner,"source":member.source,
                "strategy":strategy,"sourceCatalogSha256":member.catalog_sha256,
                "privateSingletonQualification":false,"publicSourceVector":false},
            "holds":[member]
        });
        let row = Row {
            id, principal: "alice".into(), expires: InstantValue { epoch_second: 2_000_000_000, nano: 0 },
            intent: vec![1], document: serde_json::to_vec(&doc).unwrap(), holds: vec![hold],
            control: Control::default(),
        };
        (row, source)
    }

    #[test]
    fn intended_member_already_binds_the_original_reader_and_immutable_publication() {
        let (mut row, source) = candidate("MATERIALIZED");
        row.holds[0].phase = 1;
        row.holds[0].lance.as_mut().unwrap().co_located = false;
        assert!(ordinary_lance_owner(&row, &row.holds[0], &source));
        row.principal = "other".into();
        assert!(!ordinary_lance_owner(&row, &row.holds[0], &source));
        row.principal = "alice".into();
        row.holds[0].lance.as_mut().unwrap().snapshot += 1;
        assert!(!ordinary_lance_owner(&row, &row.holds[0], &source));
        row.holds[0].lance.as_mut().unwrap().snapshot -= 1;
        row.holds[0].identity[0] ^= 1;
        assert!(!ordinary_lance_owner(&row, &row.holds[0], &source));
    }

    #[test]
    fn materialized_and_snapshot_require_the_same_original_s3_member_and_owner() {
        for strategy in ["MATERIALIZED", "SNAPSHOT"] {
            let (mut row, source) = candidate(strategy);
            assert!(ordinary_lance_owner(&row, &row.holds[0], &source));
            assert_eq!(member_location(&row, &row.holds[0]), Some(source.dataset_uri.clone()));
            let mut other = source.clone();
            other.table_id = "rebuilt".into();
            assert!(!ordinary_lance_owner(&row, &row.holds[0], &other));
            other = source.clone();
            other.dataset_uri = "oss://bucket/warehouse/files.lance".into();
            assert!(!ordinary_lance_owner(&row, &row.holds[0], &other));
            row.holds[0].lance.as_mut().unwrap().manifest = [8; 32];
            assert!(!ordinary_lance_owner(&row, &row.holds[0], &source));
            row.holds[0].lance.as_mut().unwrap().manifest = [2; 32];
            row.holds[0].lance.as_mut().unwrap().owner = "another".into();
            assert!(!ordinary_lance_owner(&row, &row.holds[0], &source));
        }
        let (row, source) = candidate("UNKNOWN");
        assert!(!ordinary_lance_owner(&row, &row.holds[0], &source));
    }
}
