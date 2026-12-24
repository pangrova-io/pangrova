//! Actual ordinary released SDK transaction bytes and the experimental action
//! envelope. This is an independent migration oracle, not a write authority.
use lance_table::{
    format::{pb, Fragment},
    transaction::{
        action::{Action, CompositeOperation, ReserveFragmentIds, UserStep},
        Operation, Transaction,
    },
};
use prost::Message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

// The existing Pangrova managed SQL producer accepts only these two normal
// operations. A composite action is not an ordinary Append or Overwrite.
fn ordinary_fragments(transaction: &Transaction) -> Option<&[Fragment]> {
    match &transaction.operation {
        Operation::Append { fragments } | Operation::Overwrite { fragments, .. } => Some(fragments),
        _ => None,
    }
}

#[test]
fn official_stable_decoder_reads_original_ordinary_sdk_sidecars() {
    for (variable, sdk) in [
        ("PANGROVA_LANCE_TRANSACTION_LEGACY_FIXTURE_ROOT", "0.20.0"),
        ("PANGROVA_LANCE_TRANSACTION_MODERN_FIXTURE_ROOT", "14.0.3"),
    ] {
        let root =
            PathBuf::from(std::env::var(variable).expect("Generate official transaction fixtures"));
        let fixture: Value =
            serde_json::from_slice(&std::fs::read(root.join("transactions.json")).unwrap())
                .unwrap();
        assert_eq!(fixture["sdk"], sdk);
        let entries = fixture["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        for entry in entries {
            // The exact original bytes, not regenerated protobuf, are the
            // identity of an accepted producer receipt.
            let file = root.join(entry["file"].as_str().unwrap());
            let bytes = std::fs::read(file).unwrap();
            assert_eq!(bytes.len() as u64, entry["size"].as_u64().unwrap());
            assert_eq!(
                crate::write::write_identity::hex_digest(&Sha256::digest(&bytes)),
                entry["sha256"].as_str().unwrap()
            );
            let wire = pb::Transaction::decode(bytes.as_slice()).unwrap();
            let transaction = Transaction::try_from(wire).unwrap();
            assert_eq!(
                transaction.read_version,
                entry["read_version"].as_u64().unwrap()
            );
            assert!(!transaction.uuid.is_empty());
            match &transaction.operation {
                Operation::Overwrite {
                    schema,
                    initial_bases,
                    ..
                } => {
                    assert_eq!(entry["operation"], "overwrite");
                    assert_eq!(schema.fields.len(), 1);
                    assert_eq!(schema.fields[0].name, "key");
                    assert!(initial_bases.as_ref().is_none_or(|bases| bases.is_empty()));
                }
                Operation::Append { .. } => assert_eq!(entry["operation"], "append"),
                _ => panic!("Ordinary released SDK sidecar changed operation kind"),
            }
            let fragments = ordinary_fragments(&transaction).unwrap();
            let rows = fragments
                .iter()
                .map(|fragment| {
                    assert!(fragment.deletion_file.is_none() && fragment.row_id_meta.is_none());
                    assert!(fragment.files.iter().all(|file| file.base_id.is_none()));
                    fragment.physical_rows.unwrap() as u64
                })
                .sum::<u64>();
            assert_eq!(rows, entry["rows"].as_u64().unwrap());
        }
    }
}

#[test]
fn official_composite_action_wire_is_distinct_from_ordinary_sql_writes() {
    let operation = Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
        "Reserve one fragment for a later write",
        vec![Action::ReserveFragmentIds(ReserveFragmentIds { count: 1 })],
    )]));
    let transaction = Transaction::new(2, operation, Some("fixture-intent".to_owned()));
    let wire = pb::Transaction::try_from(&transaction).unwrap();
    assert!(matches!(
        wire.operation.as_ref(),
        Some(pb::transaction::Operation::CompositeOperation(_))
    ));
    let bytes = wire.encode_to_vec();
    let resolved =
        Transaction::try_from(pb::Transaction::decode(bytes.as_slice()).unwrap()).unwrap();
    assert_eq!(resolved, transaction);
    assert!(ordinary_fragments(&resolved).is_none());
}
