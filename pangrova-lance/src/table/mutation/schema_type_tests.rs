use super::*;
use crate::{
    canonical::pangrova::protocol::v2::{checksum, Checksum, LanceMutationIntent, LanceMutationSource,
        LancePartitionReadReceipts, prepare_schema_evolution_request::Change},
    write::snapshot_change::{prepare_initial_from_original_winners, OriginalInitialWinner},
    write::staged_writer::ModernStagedWriter,
};
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions, write_message};
use lance_table::{format::pb, transaction::TransactionBuilder};
use object_store::{memory::InMemory, ObjectStore};
use prost::Message;
use uuid::Uuid;

const TIME: u64 = 1_765_000_000_000_000_000;
const BUDGET: u64 = 8 << 20;

async fn put(store: &Arc<dyn ObjectStore>, path: &str, bytes: Vec<u8>) -> (ExactObject, LanceReadObjectReceipt) {
    let key = Path::from(format!("ordinary/{path}"));
    let sha = Sha256::digest(&bytes).to_vec();
    store.put(&key, bytes.into()).await.unwrap();
    let object = crate::table::control_metadata::observe(store.as_ref(), &key, None).await.unwrap();
    (ExactObject::new(store.clone(), object, 64 * 1024).unwrap(), LanceReadObjectReceipt {
        relative_path: path.into(), content_sha256: Some(Checksum {
            algorithm: checksum::Algorithm::Sha256 as i32, digest: sha,
        }), ..Default::default()
    })
}

async fn original(store: &Arc<dyn ObjectStore>)
    -> (Arc<SnapshotReadSession>, LanceReadObjectReceipt, LanceReadObjectReceipt) {
    let root = Path::from("ordinary");
    let arrow = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int32, true)]));
    let schema = ModernStagedWriter::initial_dataset_schema(arrow.as_ref()).unwrap();
    let fence = legacy_digest(arrow.as_ref()).unwrap();
    let batch = RecordBatch::try_new(arrow, vec![
        Arc::new(Int64Array::from(vec![11, 22, 33])),
        Arc::new(Int32Array::from_iter([Some(i32::MIN), None, Some(i32::MAX)])),
    ]).unwrap();
    let mut stage = ModernStagedWriter::open_for_accepted_schema(&std::env::temp_dir(),
        BUDGET, 64 * 1024, V2, &schema).unwrap();
    stage.write(&batch).await.unwrap();
    stage.finish().await.unwrap().unwrap();
    let mut bytes = vec![];
    stage.closed_stage().unwrap().transfer_into(&mut bytes, &mut [0; 113]).unwrap();
    let (file, member) = put(store, "data/source.lance", bytes).await;
    let digest = digest32(member.content_sha256.as_ref()).unwrap();
    let fragment = stage.closed_facts().unwrap().fragment_after_readback(&schema, V2, "source.lance", digest).unwrap();
    stage.close_completed_stage().unwrap();
    let expected_uuid = Uuid::new_v4();
    let txn = TransactionBuilder::new(0, Operation::Overwrite { fragments: vec![fragment],
        schema, config_upsert_values: None, initial_bases: None }).uuid(expected_uuid.to_string()).build();
    let (transaction, tx) = put(store, "stage.pb", pb::Transaction::try_from(&txn).unwrap().encode_to_vec()).await;
    let winner = OriginalInitialWinner { data: vec![(file.clone(), digest)], transaction,
        transaction_sha256: digest32(tx.content_sha256.as_ref()).unwrap(), expected_uuid, rows: 3 };
    let id = "a".repeat(64);
    let initial = prepare_initial_from_original_winners(&root, &[winner], fence, &id, Uuid::new_v4(),
        TIME.into(), BUDGET).await.unwrap().freeze_in_memory(BUDGET).await.unwrap();
    let (manifest, receipt) = put(store, &format!("_pangrova/prepared/{id}.manifest"), initial.manifest_bytes).await;
    let session = SnapshotReadSession::open(SnapshotReadInput {
        membership: ReadMembership::CatalogV1 { id, schema_sha256: fence },
        version: 1, manifest_sha256: initial.candidate_manifest_sha256, manifest, dataset_root: root,
        bases: HashMap::new(), objects: HashMap::from([((None, file.location().clone()), file)]),
    }, 4096, BUDGET, BUDGET as usize).await.unwrap();
    (session, receipt, member)
}

#[test]
fn published_widening_replaces_one_complete_file_and_proves_exact_values() {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let (session, base, member) = original(&store).await;
        let before = session.rewrite_batch(3).await.unwrap();
        let options = IpcWriteOptions::default();
        let payload = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
            &Schema::new(vec![Field::new("amount", DataType::Int64, true)]),
            &mut DictionaryTracker::new(false), &options);
        let mut arrow_field_schema = Vec::new();
        write_message(&mut arrow_field_schema, payload, &options).unwrap();
        let change = LanceChangeColumnType { field_id: 1, source_name: "amount".into(),
            allocated_field_id: 2, field_allocation_id: "c".repeat(64), arrow_field_schema };
        let id = "b".repeat(64);
        let uuid = Uuid::new_v4();
        let request = PrepareSchemaEvolutionRequest {
            operation: SchemaEvolutionOperation::ChangeColumnType as i32,
            column_names: vec!["amount".into()], change: Some(Change::ChangeColumnType(change.clone())),
            source: Some(LanceMutationSource {
                intent: Some(LanceMutationIntent { publication_intent_id: id.clone(),
                    transaction_uuid: uuid.to_string(), timestamp_epoch_nanos: TIME + 1 }),
                exact_receipts: Some(LancePartitionReadReceipts { objects: vec![member],
                    manifest: Some(base.clone()), ..Default::default() }),
                ..Default::default()
            }), ..Default::default()
        };
        let mut wrong = change.clone();
        wrong.allocated_field_id = 1;
        assert!(session.widening(&request, &wrong).await.is_err());
        wrong.allocated_field_id = 2;
        wrong.field_id = 0;
        assert!(session.widening(&request, &wrong).await.is_err());
        let (prepared, bytes) = session.prepare_type_change(&request, &change, &id, uuid,
            (TIME + 1).into()).await.unwrap();
        assert_eq!(prepared.manifest.fragments[0].files[0].fields.as_ref(), &[0, 2]);
        assert_eq!(prepared.manifest.fragments[0].row_id_meta, session.manifest.fragments[0].row_id_meta);
        let sealed = prepared.freeze_in_memory(BUDGET).await.unwrap();
        let (manifest, header) = put(&store, &format!("_pangrova/prepared/{id}.manifest"), sealed.manifest_bytes).await;
        let (transaction, tx) = put(&store, &format!("_transactions/{}", sealed.transaction_file),
            sealed.transaction_bytes).await;
        let (data, output) = put(&store, &format!("data/{uuid}.lance"), bytes).await;
        let observe = |receipt| session.observe_type_change(&request, &change, base.clone(),
            manifest.clone(), header.clone(), transaction.clone(), tx.clone(), 2, data.clone(), receipt);
        let mut corrupted = output.clone();
        corrupted.content_sha256.as_mut().unwrap().digest[0] ^= 1;
        assert!(observe(&corrupted).await.is_err());
        let (old, current, _) = observe(&output).await.unwrap();
        assert_eq!(old.rows, 3);
        assert_eq!(current.rows, old.rows);
        assert_eq!(old.fields[1].field_id, 1);
        assert_eq!(current.fields[1].field_id, 2);
        assert_eq!(current.members[0].relative_path, output.relative_path);
        assert_eq!(before, session.rewrite_batch(3).await.unwrap());
    });
}
