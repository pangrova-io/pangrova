use super::*;
use crate::{
    table::control_metadata::observe,
    qualification::fixture_scope::{load_fixture_scope, number, snapshot_input as input},
};
use arrow_array::{ffi, Array, Int32Array, StringArray};
use object_store::{local::LocalFileSystem, ObjectStore};
use serde_json::{json, Value};
use std::path::{Path as FsPath, PathBuf};

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}
fn root(name: &str) -> PathBuf {
    PathBuf::from(std::env::var(name).expect("Generate official pinned SDK fixtures first"))
}
fn hash(value: &Value) -> [u8; 32] {
    let value = value.as_str().unwrap();
    assert_eq!(value.len(), 64);
    std::array::from_fn(|i| u8::from_str_radix(&value[i * 2..i * 2 + 2], 16).unwrap())
}
async fn open(input: SnapshotReadInput) -> Result<Arc<SnapshotReadSession>> {
    SnapshotReadSession::open(input, 1_048_576, METADATA_BUDGET, METADATA_BUDGET as usize).await
}
fn import(pair: ExportedBatch) -> RecordBatch {
    let (array, schema) = pair;
    // Import the actual C Data schema before the array representation loses
    // its root metadata. Field identity remains exact in both representations.
    let declared = Arc::new(Schema::try_from(&schema).unwrap());
    let data = unsafe { ffi::from_ffi(array, &schema) }.unwrap();
    let batch = RecordBatch::from(StructArray::from(data));
    assert_eq!(batch.schema().fields(), declared.fields());
    batch.with_schema(declared).unwrap()
}
fn scalar(array: &dyn Array, row: usize) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }
    match array.data_type() {
        DataType::Int32 => json!(array
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(row)),
        DataType::Int64 => json!(array
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(row)),
        DataType::Utf8 => json!(array
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(row)),
        other => panic!("Unexpected fixture scalar type {other}"),
    }
}

/// An opaque Native reader must be able to outlive the admission caller
/// without a self-referential borrow or cloning the immutable manifest.
#[test]
fn owned_partition_retains_exact_snapshot_until_close_and_c_data_lives_on() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT");
        let doc: Value = serde_json::from_slice(
            &std::fs::read(root.join("schema-evolution-fixtures.json")).unwrap(),
        )
        .unwrap();
        let fixture = doc["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["label"] == "initial")
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = open(input(&root, fixture, &store).await).await.unwrap();
        let weak = Arc::downgrade(&session);
        let expected_schema = session.schema();
        let fragment = &fixture["fragments"][0];
        let id = number(&fragment["id"]);
        let rows = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| number(&row["_rowaddr"]) >> 32 == id)
            .collect::<Vec<_>>();
        let mut reader = session
            .partition(
                id,
                number(&fragment["rows"]),
                hash(&fixture["manifest"]["sha256"]),
                legacy_digest(&session.schema()).unwrap(),
            )
            .unwrap();
        reader.set_projection(&["key", ROW_POSITION]).unwrap();
        drop(session);
        assert!(weak.upgrade().is_some());
        let declared = reader.export_schema().unwrap();
        assert_eq!(Schema::try_from(&declared).unwrap(), expected_schema);
        drop(declared);
        let mut exported = Vec::new();
        while let Some(pair) = reader.next(2).await.unwrap() {
            exported.push(pair);
        }
        drop(reader);
        assert!(weak.upgrade().is_none());
        let mut actual = Vec::new();
        for pair in exported {
            let batch = import(pair);
            for row in 0..batch.num_rows() {
                actual.push((
                    scalar(batch.column(0).as_ref(), row),
                    scalar(batch.column(1).as_ref(), row),
                ));
            }
        }
        let mut expected = rows
            .iter()
            .map(|row| {
                (
                    row["key"].clone(),
                    json!(number(&row["_rowaddr"]) & u64::from(u32::MAX)),
                )
            })
            .collect::<Vec<_>>();
        expected.sort_by_key(|(_, position)| number(position));
        assert_eq!(actual, expected);
    });
}

#[test]
fn official_row_delete_preserves_parent_and_reopens_inline_visibility() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let document: Value = serde_json::from_slice(&std::fs::read(root.join("lineage-fixtures.json")).unwrap()).unwrap();
        let fixture = document.as_array().unwrap().iter().find(|entry| entry["label"] == "2.0-inline").unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = open(input(&root, fixture, &store).await).await.unwrap();
        let mut change = session.prepare_row_delete(
            &[1, 4, 5, 6, 7, 1], &"7".repeat(64), uuid::Uuid::new_v4(), session.manifest.timestamp_nanos + 1,
        ).await.unwrap();
        assert_eq!(change.source_manifest_sha256, session.manifest_sha256);
        assert_eq!(change.transaction.read_version, session.manifest.version);
        assert_eq!(change.manifest.version, session.manifest.version + 1);
        let sdk = LanceStore::memory();
        let dataset_root = session.objects.root(None).unwrap().clone();
        let intent = "7".repeat(64);
        let path = dataset_root.clone().join("_pangrova").join("prepared").join(format!("{intent}.manifest"));
        lance_table::io::commit::write_manifest_file_to_path(&sdk, &mut change.manifest, None, &path, Some(lance_table::format::Transaction::try_from(&change.transaction).unwrap())).await.unwrap();
        let accepted = read_manifest(&sdk, &path, None).await.unwrap();
        assert_eq!(accepted.fragments.len(), 2);
        let first = &accepted.fragments[0];
        let deletion = first.deletion_file.as_ref().unwrap();
        assert_eq!(deletion.num_deleted_rows, Some(1));
        assert!(deletion.is_inline());
        let official = lance_table::io::deletion::read_deletion_file(first.id, deletion, &path, &sdk).await.unwrap();
        assert_eq!(official.iter().collect::<Vec<_>>(), vec![1]);
        assert_eq!(accepted.fragments[1], session.manifest.fragments[2]);
        assert!(session.manifest.fragments[0].deletion_file.is_none());
        let mut objects = session.objects.clone();
        let raw = sdk.read_one_all(&path).await.unwrap();
        let digest: [u8; 32] = Sha256::digest(&raw).into();
        objects.authority = SnapshotAuthority::verified(path.clone(), accepted.version, crate::write::write_identity::hex_digest(&Sha256::digest(&raw)));
        let post = StableRowScope::from_manifest("delete-candidate".into(), &accepted, &objects, 1_048_576, METADATA_BUDGET).await.unwrap();
        assert_eq!(post.visible_rows(), 7);
        // A normal selected partition may read physical row positions using
        // the manifest alone. No synthetic deletion path or object receipt.
        let schema_sha256 = legacy_digest(&session.schema()).unwrap();
        let receipt = observe(sdk.inner.as_ref(), &path, None).await.unwrap();
        let current = open(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 { id: intent, schema_sha256 },
            version: accepted.version, manifest_sha256: digest,
            manifest: ExactObject::new(sdk.inner.clone(), receipt, 1 << 20).unwrap(),
            dataset_root, bases: HashMap::new(), objects: HashMap::new(),
        }).await.unwrap();
        let first_page = current.partition_page(None, 1).unwrap();
        assert_eq!(first_page.partitions, vec![ManifestPartition {
            partition_id: 0, physical_rows: 4, visible_rows: Some(3),
        }]);
        assert_eq!(first_page.next_partition_id, Some(0));
        let final_page = current.partition_page(Some(0), 1).unwrap();
        assert_eq!(final_page.partitions, vec![ManifestPartition {
            partition_id: 2, physical_rows: 4, visible_rows: Some(4),
        }]);
        assert!(final_page.next_partition_id.is_none());
        let mut partition = current.partition(0, 4, digest, schema_sha256).unwrap();
        partition.set_projection(&[ROW_POSITION]).unwrap();
        assert!(partition.required_objects().unwrap().is_empty());
        let mut selected = partition.into_exact_selection().unwrap();
        let batch = import(selected.next(4).await.unwrap().unwrap());
        let returned: Vec<_> = (0..batch.num_rows()).map(|row| scalar(batch.column(0).as_ref(), row)).collect();
        assert_eq!(returned, vec![json!(0), json!(2), json!(3)]);
        assert!(selected.next(4).await.unwrap().is_none());
        let before = session.stable_rows.get().unwrap();
        assert_eq!(before.visible_rows(), 12);
        assert_eq!(before.resolve(1).unwrap().address().row_offset(), 1);
        for id in [0, 2, 3, 8, 9, 10, 11] {
            assert_eq!(post.resolve(id).unwrap().address(), before.resolve(id).unwrap().address());
        }
    });
}

#[cfg(all(feature = "official-candidate", feature = "qualification"))]
#[test]
fn native_mutation_scope_derives_actual_complete_sdk_dependencies() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let fixtures: Value = serde_json::from_slice(
            &std::fs::read(root.join("lineage-fixtures.json")).unwrap(),
        ).unwrap();
        let fixture = fixtures.as_array().unwrap().iter()
            .find(|entry| entry["label"] == "2.0-inline").unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let accepted = input(&root, fixture, &store).await;
        let session = SnapshotReadSession::open(accepted, 4096, 8 * 1024 * 1024,
            MAX_DECODED_BYTES).await.unwrap();
        session.require_complete_mutation_scope().unwrap();
        // Source is the already admitted real SDK closure; Native must not
        // compute a mutation from a manifest-only receipt selection.
        let mut manifest_only = input(&root, fixture, &store).await;
        manifest_only.objects.clear();
        let incomplete = SnapshotReadSession::open(manifest_only, 4096,
            8 * 1024 * 1024, MAX_DECODED_BYTES).await.unwrap();
        assert!(incomplete.require_complete_mutation_scope().is_err());
    });
}

#[test]
fn native_mutation_freezes_real_official_candidate_bytes_before_publication() {
    runtime().block_on(async {
        use object_store::ObjectStoreExt;
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("lineage-fixtures.json")).unwrap(),
        ).unwrap();
        let fixture = document.as_array().unwrap().iter()
            .find(|entry| entry["label"] == "2.0-inline").unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = open(input(&root, fixture, &store).await).await.unwrap();
        let intent = "8".repeat(64);
        let transaction = uuid::Uuid::new_v4();
        let change = session.prepare_row_delete(&[1], &intent, transaction,
            session.manifest.timestamp_nanos + 1).await.unwrap();
        let original = change.transaction_bytes.clone();
        let expected_fragments = change.manifest.fragments.clone();
        let frozen = change.freeze_candidate(&std::env::temp_dir(), METADATA_BUDGET)
            .await.unwrap();
        assert_eq!(frozen.source_manifest_sha256, session.manifest_sha256);
        assert_eq!(frozen.version, session.manifest.version + 1);
        assert_eq!(frozen.publication_intent_id, intent);
        assert_eq!(frozen.transaction_uuid, transaction.hyphenated().to_string());
        assert_eq!(frozen.transaction_file, format!("{}-{transaction}.txn", session.manifest.version));
        assert_eq!(frozen.transaction_bytes, original);
        assert_eq!(frozen.transaction_sha256, <[u8; 32]>::from(Sha256::digest(&original)));
        assert_eq!(frozen.candidate_manifest_sha256,
            <[u8; 32]>::from(Sha256::digest(&frozen.manifest_bytes)));
        let sdk = LanceStore::memory();
        let path = Path::from("private-candidate.manifest");
        sdk.inner.put(&path, frozen.manifest_bytes.into()).await.unwrap();
        let reopened = read_manifest(&sdk, &path, None).await.unwrap();
        assert_eq!(reopened.fragments, expected_fragments);
        assert_eq!(reopened.version, frozen.version);
        assert_eq!(reopened.tag.as_deref(), Some(intent.as_str()));
        assert!(session.manifest.fragments[0].deletion_file.is_none());
    });
}

#[cfg(feature = "official-candidate")]
#[test]
fn joined_mutation_sdk_project_preserves_selected_field_ids_and_carrier_receipts() {
    runtime().block_on(async {
        use object_store::ObjectStoreExt;
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("lineage-fixtures.json")).unwrap(),
        ).unwrap();
        let fixture = document.as_array().unwrap().iter()
            .find(|entry| entry["label"] == "2.0-inline").unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = SnapshotReadSession::open(input(&root, fixture, &store).await,
            4096, 8 * 1024 * 1024, MAX_DECODED_BYTES).await.unwrap();
        let key_id = session.manifest.schema.fields.iter()
            .find(|field| field.name == "key").unwrap().id;
        let value_id = session.manifest.schema.fields.iter()
            .find(|field| field.name == "value").unwrap().id;
        let timestamp = session.manifest.timestamp_nanos + 1;
        let intent = "9".repeat(64);
        let renamed = session.prepare_schema_field_change(key_id, "key", Some("renamed_key"),
            &intent, uuid::Uuid::new_v4(), timestamp).await.unwrap();
        let renamed_key = renamed.manifest.schema.fields.iter()
            .find(|field| field.id == key_id).unwrap();
        assert_eq!(renamed_key.name, "renamed_key");
        assert_eq!(renamed.manifest.fragments, session.manifest.fragments);
        let dropped = session.prepare_schema_field_change(value_id, "value", None,
            &intent, uuid::Uuid::new_v4(), timestamp).await.unwrap();
        assert!(!dropped.manifest.schema.fields.iter().any(|field| field.id == value_id));
        assert_eq!(dropped.manifest.fragments, session.manifest.fragments);
        let frozen = dropped.freeze_in_memory(8 * 1024 * 1024).await.unwrap();
        assert_eq!(frozen.source_manifest_sha256, session.manifest_sha256);
        assert_eq!(frozen.version, session.manifest.version + 1);
        assert_eq!(frozen.transaction_sha256, <[u8; 32]>::from(Sha256::digest(&frozen.transaction_bytes)));
        assert_eq!(frozen.candidate_manifest_sha256, <[u8; 32]>::from(Sha256::digest(&frozen.manifest_bytes)));
        let sdk = LanceStore::memory();
        let path = Path::from("private-schema-candidate.manifest");
        sdk.inner.put(&path, frozen.manifest_bytes.into()).await.unwrap();
        let reopened = read_manifest(&sdk, &path, None).await.unwrap();
        assert_eq!(reopened.fragments, session.manifest.fragments);
        assert!(reopened.schema.fields.iter().any(|field| field.id == key_id && field.name == "key"));
        assert!(!reopened.schema.fields.iter().any(|field| field.id == value_id));
        assert!(session.manifest.schema.fields.iter().any(|field| field.id == value_id));
    });
}

#[cfg(feature = "official-candidate")]
#[test]
fn actual_joined_drop_candidate_reopens_its_original_sdk_manifest_and_sidecar() {
    runtime().block_on(async {
        use object_store::ObjectStoreExt;
        use crate::canonical::pangrova::protocol::v2::{
            checksum::Algorithm, prepare_schema_evolution_request::Change,
            observe_schema_mutation_result::Change as ObservedChange,
            Checksum, LanceDropField, LanceMutationIntent, LanceMutationSource,
            LanceReadObjectReceipt, PrepareSchemaEvolutionRequest,
        };
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("lineage-fixtures.json")).unwrap(),
        ).unwrap();
        let fixture = document.as_array().unwrap().iter()
            .find(|entry| entry["label"] == "2.0-inline").unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = SnapshotReadSession::open(input(&root, fixture, &store).await,
            4096, 8 * 1024 * 1024, MAX_DECODED_BYTES).await.unwrap();
        let field_id = session.manifest.schema.fields.iter().find(|field| field.name == "value").unwrap().id;
        let old_rows = session.stable_scope().await.unwrap().visible_rows();
        let intent_id = "b".repeat(64);
        let transaction_id = uuid::Uuid::new_v4();
        let timestamp = session.manifest.timestamp_nanos + 1;
        let frozen = session.prepare_schema_field_change(field_id, "value", None, &intent_id,
            transaction_id, timestamp).await.unwrap()
            .freeze_in_memory(8 * 1024 * 1024).await.unwrap();

        // Isolated fixture storage retains the actual completed candidate
        // bytes. The observer gets only selected receipts and objects, not
        // another PreparedSnapshotChange.
        let base = session.objects.root(None).unwrap();
        let candidate_relative = format!("_pangrova/prepared/{intent_id}.manifest");
        let transaction_relative = format!("_transactions/{}", frozen.transaction_file);
        let candidate_path = base.clone().join("_pangrova").join("prepared").join(format!("{intent_id}.manifest"));
        let transaction_path = base.clone().join("_transactions").join(frozen.transaction_file.clone());
        let output_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        output_store.put(&candidate_path, frozen.manifest_bytes.into()).await.unwrap();
        output_store.put(&transaction_path, frozen.transaction_bytes.into()).await.unwrap();
        let output_object = |receipt| ExactObject::new(output_store.clone(), receipt, 8 * 1024 * 1024).unwrap();
        let candidate_object = output_object(observe(output_store.as_ref(), &candidate_path, None).await.unwrap());
        let transaction_object = output_object(observe(output_store.as_ref(), &transaction_path, None).await.unwrap());
        let receipt = |relative_path, digest: [u8; 32]| LanceReadObjectReceipt {
            relative_path, revision: None,
            content_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32, digest: digest.to_vec() }),
        };
        let base_receipt = receipt(fixture["manifest"]["path"].as_str().unwrap().to_owned(), session.manifest_sha256);
        let candidate_receipt = receipt(candidate_relative, frozen.candidate_manifest_sha256);
        let transaction_receipt = receipt(transaction_relative, frozen.transaction_sha256);
        let change = LanceDropField { field_id, source_name: "value".to_owned() };
        let request = PrepareSchemaEvolutionRequest {
            source: Some(LanceMutationSource {
                intent: Some(LanceMutationIntent {
                    publication_intent_id: intent_id,
                    transaction_uuid: transaction_id.hyphenated().to_string(),
                    timestamp_epoch_nanos: u64::try_from(timestamp).unwrap(),
                }), ..Default::default()
            }),
            change: Some(Change::DropField(change.clone())),
            ..Default::default()
        };
        let (before, after, observed_change) = session.observe_schema_mutation(&request, base_receipt,
            candidate_object, candidate_receipt, transaction_object,
            transaction_receipt, frozen.version).await.unwrap();
        assert_eq!(observed_change, ObservedChange::DropField(change));
        assert_eq!(before.rows, old_rows);
        assert_eq!(after.rows, old_rows);
        assert_eq!(before.members, after.members);
        assert!(before.fields.iter().any(|field| field.field_id == field_id));
        assert!(!after.fields.iter().any(|field| field.field_id == field_id));
        assert_eq!(before.fields.into_iter().filter(|field| field.field_id != field_id).collect::<Vec<_>>(),
            after.fields);
        assert_ne!(before.schema_sha256, after.schema_sha256);
        assert_eq!(before.field_codec_sha256, after.field_codec_sha256);
    });
}

#[cfg(feature = "official-candidate")]
#[test]
fn actual_joined_row_deletion_observes_inline_and_whole_fragment_visibility() {
    runtime().block_on(async {
        use object_store::ObjectStoreExt;
        use crate::canonical::pangrova::protocol::v2::{
            checksum::Algorithm, Checksum, LanceMutationIntent, LanceMutationSource,
            LanceReadObjectReceipt, PrepareRowDeleteRequest,
        };
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("lineage-fixtures.json")).unwrap(),
        ).unwrap();
        let fixture = document.as_array().unwrap().iter()
            .find(|entry| entry["label"] == "2.0-inline").unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = SnapshotReadSession::open(input(&root, fixture, &store).await,
            4096, 8 * 1024 * 1024, MAX_DECODED_BYTES).await.unwrap();
        let removed = vec![1, 4, 5, 6, 7];
        let old_rows = session.stable_scope().await.unwrap().visible_rows();
        let intent_id = "c".repeat(64);
        let transaction_id = uuid::Uuid::new_v4();
        let timestamp = session.manifest.timestamp_nanos + 1;
        let frozen = session.prepare_row_delete(&removed, &intent_id,
            transaction_id, timestamp).await.unwrap()
            .freeze_in_memory(8 * 1024 * 1024).await.unwrap();

        // Isolated fixture storage retains the actual completed candidate
        // bytes. The observer gets only selected receipts and objects, not
        // another PreparedSnapshotChange.
        let base = session.objects.root(None).unwrap();
        let candidate_relative = format!("_pangrova/prepared/{intent_id}.manifest");
        let transaction_relative = format!("_transactions/{}", frozen.transaction_file);
        let candidate_path = base.clone().join("_pangrova").join("prepared").join(format!("{intent_id}.manifest"));
        let transaction_path = base.clone().join("_transactions").join(frozen.transaction_file.clone());
        let output_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        output_store.put(&candidate_path, frozen.manifest_bytes.into()).await.unwrap();
        output_store.put(&transaction_path, frozen.transaction_bytes.into()).await.unwrap();
        let output_object = |receipt| ExactObject::new(output_store.clone(), receipt, 8 * 1024 * 1024).unwrap();
        let candidate_object = output_object(observe(output_store.as_ref(), &candidate_path, None).await.unwrap());
        let transaction_object = output_object(observe(output_store.as_ref(), &transaction_path, None).await.unwrap());
        let receipt = |relative_path, digest: [u8; 32]| LanceReadObjectReceipt {
            relative_path, revision: None,
            content_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32, digest: digest.to_vec() }),
        };
        let base_receipt = receipt(fixture["manifest"]["path"].as_str().unwrap().to_owned(), session.manifest_sha256);
        let candidate_receipt = receipt(candidate_relative, frozen.candidate_manifest_sha256);
        let transaction_receipt = receipt(transaction_relative, frozen.transaction_sha256);
        let request = PrepareRowDeleteRequest {
            source: Some(LanceMutationSource {
                intent: Some(LanceMutationIntent {
                    publication_intent_id: intent_id,
                    transaction_uuid: transaction_id.hyphenated().to_string(),
                    timestamp_epoch_nanos: u64::try_from(timestamp).unwrap(),
                }), ..Default::default()
            }),
            stable_row_ids: removed.clone(),
            ..Default::default()
        };
        let (before, after, observed_removed) = session.observe_row_deletion(&request, base_receipt,
            candidate_object, candidate_receipt, transaction_object,
            transaction_receipt, frozen.version).await.unwrap();
        assert_eq!(observed_removed, removed);
        assert_eq!(before.rows, old_rows);
        assert_eq!(after.rows, old_rows - removed.len() as u64);
        assert!(before.members.len() > after.members.len());
        assert_eq!(before.fields, after.fields);
        assert_eq!(before.schema_sha256, after.schema_sha256);
        assert_eq!(before.field_codec_sha256, after.field_codec_sha256);
        assert!(session.stable_scope().await.unwrap().resolve(1).is_ok());
    });
}


#[test]
fn ordinary_append_stage_encodes_a_real_accepted_v20_snapshot_schema() {
    verify_ordinary_append("2.0-inline", lance_file::version::ConcreteFileVersion::V2_0);
}

#[test]
fn ordinary_append_stage_encodes_a_real_accepted_v22_snapshot_schema() {
    verify_ordinary_append("2.2-inline", lance_file::version::ConcreteFileVersion::V2_2);
}

#[test]
fn empty_ordinary_append_finishes_without_a_spill_or_dataset_object() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("lineage-fixtures.json")).unwrap(),
        ).unwrap();
        let fixture = document.as_array().unwrap().iter()
            .find(|entry| entry["label"] == "2.2-inline").unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = open(input(&root, fixture, &store).await).await.unwrap();
        let dataset = session.objects.root(None).unwrap();
        let inventory = || async {
            let mut objects = store.list(Some(dataset)).try_collect::<Vec<_>>().await.unwrap();
            objects.sort_by(|left, right| left.location.cmp(&right.location));
            objects
        };
        let original = inventory().await;
        assert!(original.iter().any(|object| object.location == *session.manifest_object.location()));

        let empty = RecordBatch::new_empty(Arc::new(session.schema()));
        let spill = append_spill_directory();
        let mut stage = session.stage_ordinary_append(&spill, 1_048_576, 65_536).await.unwrap();
        assert_eq!(std::fs::read_dir(&spill).unwrap().count(), 1);
        stage.write(&empty).await.unwrap();
        assert!(stage.finish().await.unwrap().is_none());
        std::fs::remove_dir(&spill).unwrap();
        assert!(stage.finish().await.unwrap().is_none());
        assert_eq!(inventory().await, original);
    });
}

#[test]
fn assembles_ordinary_append_from_multiple_verified_files_on_exact_parent() {
    runtime().block_on(async {
        use lance_table::{format::RowIdMeta, rowids::read_row_ids};
        use object_store::ObjectStoreExt;
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("lineage-fixtures.json")).unwrap()
        ).unwrap();
        let fixture = document.as_array().unwrap().iter()
            .find(|entry| entry["label"] == "2.2-inline").unwrap();
        let original_store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = open(input(&root, fixture, &original_store).await).await.unwrap();
        let fragment = &fixture["fragments"][0];
        let expected_schema = session.schema();
        let mut partition = session.partition(
            number(&fragment["id"]), number(&fragment["rows"]),
            hash(&fixture["manifest"]["sha256"]), legacy_digest(&expected_schema).unwrap(),
        ).unwrap();
        let original = import(partition.next(2).await.unwrap().unwrap());
        assert_eq!(original.num_rows(), 2);
        let output_store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let mut files = Vec::new();
        let mut outputs = Vec::new();
        let spill = append_spill_directory();
        for (index, name) in ["ordinary-first.lance", "ordinary-second.lance"].into_iter().enumerate() {
            let mut stage = session.stage_ordinary_append(&spill, 1_048_576, 65_536).await.unwrap();
            stage.write(&original.slice(index, 1)).await.unwrap();
            let summary = stage.finish().await.unwrap().unwrap();
            let mut bytes = Vec::new();
            stage.transfer_into(&mut bytes, &mut [0; 257]).unwrap();
            assert_eq!(bytes.len() as u64, summary.size_bytes);
            let path = session.objects.root(None).unwrap().clone().join("data").join(name);
            output_store.put(&path, bytes.into()).await.unwrap();
            let receipt = observe(output_store.as_ref(), &path, None).await.unwrap();
            let output = ExactObject::new(output_store.clone(), receipt, 1_048_576).unwrap();
            files.push(session.complete_ordinary_append_file(&mut stage, &output, name).await.unwrap());
            assert!(std::fs::read_dir(&spill).unwrap().next().is_none());
            outputs.push(output);
        }
        std::fs::remove_dir(&spill).unwrap();
        let mut candidate = session.prepare_ordinary_append_many(
            &files, &"e".repeat(64), uuid::Uuid::new_v4(), session.manifest.timestamp_nanos + 1,
        ).await.unwrap();
        assert_eq!(candidate.source_manifest_sha256, session.manifest_sha256);
        assert_eq!(candidate.transaction.read_version, session.manifest.version);
        assert_eq!(candidate.manifest.next_row_id, session.manifest.next_row_id + 2);
        assert_eq!(candidate.files.len(), 2);
        assert_eq!(candidate.manifest.fragments[..session.manifest.fragments.len()], session.manifest.fragments[..]);

        // Persist and independently reopen the real official candidate in
        // isolation; never write to the original accepted dataset.
        let sdk = LanceStore::memory();
        let location = Path::from("isolated-multifile-append-candidate.manifest");
        let transaction = lance_table::format::Transaction::try_from(&candidate.transaction).unwrap();
        let written = lance_table::io::commit::write_manifest_file_to_path(
            &sdk, &mut candidate.manifest, None, &location, Some(transaction),
        ).await.unwrap();
        let opened = read_manifest(&sdk, &location, Some(written.size as u64)).await.unwrap();
        assert_eq!(opened.fragments, candidate.manifest.fragments);
        assert_eq!(opened.fragments[..session.manifest.fragments.len()], session.manifest.fragments[..]);
        for (index, added) in opened.fragments[session.manifest.fragments.len()..].iter().enumerate() {
            let output = &outputs[index];
            assert_eq!(candidate.files[index].receipt(), output.original_metadata());
            let Some(RowIdMeta::Inline(ids)) = added.row_id_meta.as_ref() else {
                panic!("small official append fragments carry inline stable IDs");
            };
            assert_eq!(read_row_ids(ids).unwrap().iter().collect::<Vec<_>>(),
                vec![session.manifest.next_row_id + index as u64]);
            let physical = crate::read::physical_file::open_exact_file(
                output.clone(), lance_file::version::ConcreteFileVersion::V2_2, 1, None, METADATA_BUDGET,
            ).await.unwrap();
            let names = expected_schema.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>();
            let mut decoded = crate::read::physical_file::read_projected(&physical, &names, 0..1, 1).await.unwrap();
            assert_eq!(decoded.try_next().await.unwrap().unwrap(), original.slice(index, 1));
            assert!(decoded.try_next().await.unwrap().is_none());
        }
    });
}

fn append_spill_directory() -> PathBuf {
    let path = std::env::temp_dir().join(format!("append-spill-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&path).unwrap();
    path
}

fn verify_ordinary_append(label: &str, format: lance_file::version::ConcreteFileVersion) {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT");
        let document: Value =
            serde_json::from_slice(&std::fs::read(root.join("lineage-fixtures.json")).unwrap())
                .unwrap();
        let fixture = document
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["label"] == label)
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = open(input(&root, fixture, &store).await).await.unwrap();
        let fragment = &fixture["fragments"][0];
        let expected_schema = session.schema();
        let expected_map = lance_file::versions::data_file_columns(
            format,
            &session.manifest.schema,
        );
        let mut partition = session
            .partition(
                number(&fragment["id"]),
                number(&fragment["rows"]),
                hash(&fixture["manifest"]["sha256"]),
                legacy_digest(&expected_schema).unwrap(),
            )
            .unwrap();
        let original = import(partition.next(2).await.unwrap().unwrap());
        let spill = append_spill_directory();
        let mut writer = session
            .stage_ordinary_append(&spill, 1_048_576, 65_536)
            .await
            .unwrap();
        assert_eq!(original.schema().as_ref(), &expected_schema);
        writer.write(&original).await.unwrap();
        let summary = writer.finish().await.unwrap().unwrap();
        assert_eq!(summary.num_rows, original.num_rows() as u64);
        let facts = writer.closed_facts().unwrap();
        assert_eq!(facts.format, format);
        assert!(facts.semantic_schema.matches(&expected_schema));
        assert_eq!(facts.field_ids, expected_map.0);
        assert_eq!(facts.column_indices, expected_map.1);

        // Isolated provider output is frozen by an exact receipt, never a
        // mutation of the historical dataset fixture or its original store.
        use object_store::ObjectStoreExt;
        let mut bytes = Vec::new(); // Small in-memory test destination only.
        writer.transfer_into(&mut bytes, &mut [0; 257]).unwrap();
        assert_eq!(bytes.len() as u64, summary.size_bytes);
        assert_eq!(<[u8; 32]>::from(sha2::Sha256::digest(&bytes)), facts.content_sha256);
        let allocated_name = "candidate-ordinary-append.lance";
        let output_path = session.objects.root(None).unwrap().clone()
            .join("data").join(allocated_name);
        let output_store: Arc<dyn ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        output_store.put(&output_path, bytes.into()).await.unwrap();
        let receipt = observe(output_store.as_ref(), &output_path, None).await.unwrap();
        let output = ExactObject::new(output_store, receipt, 1_048_576).unwrap();
        // Read the actual private file while its owner still holds the spill.
        let observed = observe(store.as_ref(), writer.closed_stage().unwrap().object(), None).await.unwrap();
        let exact = ExactObject::new(store, observed, 1_048_576).unwrap();
        let physical = crate::read::physical_file::open_exact_file(
            exact,
            format,
            original.num_rows() as u64,
            (format == lance_file::version::ConcreteFileVersion::V2_0)
                .then(|| legacy_digest(&expected_schema).unwrap()),
            METADATA_BUDGET,
        )
        .await
        .unwrap();
        let reopened_schema = Schema::from(physical.schema().as_ref());
        assert!(facts.semantic_schema.matches(&reopened_schema));
        let names = expected_schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        let mut decoded = crate::read::physical_file::read_projected(
            &physical,
            &names,
            0..original.num_rows() as u64,
            2,
        )
        .await
        .unwrap();
        assert_eq!(decoded.try_next().await.unwrap().unwrap(), original);
        assert!(decoded.try_next().await.unwrap().is_none());

        let transaction_id = uuid::Uuid::new_v4();
        let intent = "b".repeat(64);
        let timestamp = session.manifest.timestamp_nanos + 1;
        let mut candidate = session.prepare_ordinary_append(
            &mut writer, &output, allocated_name, &intent, transaction_id, timestamp,
        ).await.unwrap();
        std::fs::remove_dir(&spill).unwrap();
        let replay = session.prepare_ordinary_append(
            &mut writer, &output, allocated_name, &intent, transaction_id, timestamp,
        ).await.unwrap();
        assert_eq!(candidate.transaction_bytes, replay.transaction_bytes);
        assert_eq!(candidate.manifest.fragments, replay.manifest.fragments);
        assert_eq!(candidate.source_manifest_sha256, session.manifest_sha256);
        assert_eq!(candidate.transaction.read_version, session.manifest.version);
        assert_eq!(
            candidate.manifest.next_row_id,
            session.manifest.next_row_id + original.num_rows() as u64
        );
        assert_eq!(
            candidate.manifest.fragments[..session.manifest.fragments.len()],
            session.manifest.fragments[..]
        );
        let added = candidate.manifest.fragments.last().unwrap();
        assert_eq!(added.files[0].path, allocated_name);
        assert_eq!(added.files[0].file_version().unwrap(), format);
        let added_id = added.id;

        // Persist the genuine SDK candidate and transaction to the isolated
        // fixture, and reopen the exact manifest bytes before deriving the
        // stable row oracle. This is not a live Dataset commit.
        let sdk = LanceStore::memory();
        let manifest_path = Path::from("isolated-append-candidate.manifest");
        let transaction_path = Path::from(format!(
            "_transactions/{}",
            candidate.manifest.transaction_file.as_deref().unwrap()
        ));
        sdk.inner.put(&transaction_path, candidate.transaction_bytes.clone().into())
            .await.unwrap();
        lance_table::io::commit::write_manifest_file_to_path(
            &sdk,
            &mut candidate.manifest,
            None,
            &manifest_path,
            Some(lance_table::format::Transaction::try_from(&candidate.transaction).unwrap()),
        )
        .await
        .unwrap();
        let receipt = observe(sdk.inner.as_ref(), &manifest_path, None).await.unwrap();
        let manifest_object = ExactObject::new(
            sdk.inner.clone(),
            receipt,
            METADATA_BUDGET as usize,
        ).unwrap();
        let size = manifest_object.size();
        let mut chunks = manifest_object.stream_range(0..size, 65_536).await.unwrap();
        let mut digest = Sha256::new();
        while let Some(chunk) = chunks.try_next().await.unwrap() {
            digest.update(chunk);
        }
        let frozen = crate::storage::sdk::scoped_lance_store(Arc::new(
            ExactReadOnlyStore::new(manifest_object, METADATA_BUDGET),
        ));
        let accepted = read_manifest(&frozen, &manifest_path, Some(size)).await.unwrap();
        assert_eq!(accepted.fragments, candidate.manifest.fragments);
        assert_eq!(accepted.next_row_id, candidate.manifest.next_row_id);
        assert_eq!(accepted.tag, candidate.manifest.tag);
        let mut closure = session.objects.clone();
        closure.authority = crate::table::accepted_objects::SnapshotAuthority::verified(
            manifest_path,
            accepted.version,
            crate::write::write_identity::hex_digest(&digest.finalize()),
        );
        closure.receipts.insert((None, output_path), output);
        let scope = StableRowScope::from_manifest(
            "ordinary-append-candidate".to_owned(),
            &accepted,
            &closure,
            1_048_576,
            METADATA_BUDGET,
        )
        .await
        .unwrap();
        // Official SDK assigns fresh stable IDs; the complete original
        // stable-row facts and objects remain available in this candidate.
        let row = scope.resolve(session.manifest.next_row_id).unwrap();
        assert_eq!(u64::from(row.address().fragment_id()), added_id);
        assert_eq!(row.address().row_offset(), 0);
        let selected = crate::read::schema_projection::read_visible_projection(
            &accepted,
            &closure,
            std::slice::from_ref(&row),
            &["key", "value"],
            METADATA_BUDGET,
            METADATA_BUDGET as usize,
        )
        .await
        .unwrap();
        for (index, name) in ["key", "value"].iter().enumerate() {
            let original_index = original.schema().index_of(name).unwrap();
            assert_eq!(
                scalar(selected.column(index).as_ref(), 0),
                scalar(original.column(original_index).as_ref(), 0)
            );
        }
        let old_scope = StableRowScope::from_manifest(
            "original".to_owned(),
            &session.manifest,
            &session.objects,
            1_048_576,
            METADATA_BUDGET,
        )
        .await
        .unwrap();
        let before = old_scope.lineage(0).unwrap();
        let after = scope.lineage(0).unwrap();
        assert_eq!(before.row.address(), after.row.address());
        assert_eq!(
            (before.created_at, before.last_updated_at),
            (after.created_at, after.last_updated_at)
        );
    });
}

#[test]
fn owned_blob_retains_exact_snapshot_until_range_handle_closes() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT");
        let doc: Value =
            serde_json::from_slice(&std::fs::read(root.join("blob-fixtures.json")).unwrap())
                .unwrap();
        let fixture = doc
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["label"] == "managed-before")
            .unwrap();
        let row = fixture["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| !r["descriptor"].is_null() && number(&r["descriptor"]["kind"]) == 4)
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = open(input(&root, fixture, &store).await).await.unwrap();
        let weak = Arc::downgrade(&session);
        let blob = session
            .blob(number(&row["row_id"]), "payload")
            .await
            .unwrap()
            .unwrap();
        drop(session);
        assert!(weak.upgrade().is_some());
        let mut stream = blob.stream_range(0..blob.size(), 17).await.unwrap();
        drop(blob);
        assert!(weak.upgrade().is_some());
        let mut bytes = 0u64;
        let mut digest = Sha256::new();
        while let Some(chunk) = stream.try_next().await.unwrap() {
            assert!(!chunk.is_empty() && chunk.len() <= 17);
            bytes += chunk.len() as u64;
            digest.update(chunk);
        }
        assert_eq!(bytes, number(&row["size"]));
        assert_eq!(<[u8; 32]>::from(digest.finalize()), hash(&row["sha256"]));
        drop(stream);
        assert!(weak.upgrade().is_none());
    });
}

#[test]
fn selected_blob_field_and_physical_row_keep_the_official_descriptor_range_lazy() {
    use crate::blob::descriptor::BlobPlacement;
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT");
        let doc: Value = serde_json::from_slice(
            &std::fs::read(root.join("blob-fixtures.json")).unwrap()).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut placements = Vec::new();
        let mut saw_empty = false;
        let mut saw_null = false;
        let mut saw_spilled = false;
        for fixture in doc.as_array().unwrap() {
            let session = open(input(&root, fixture, &store).await).await.unwrap();
            let field_id = session.manifest.schema.fields.iter().find(|field| field.name == "payload").unwrap().id;
            for row in fixture["rows"].as_array().unwrap() {
                if !row["descriptor"].is_null() && number(&row["descriptor"]["kind"]) == 3 {
                    continue; // independent external authority is a separate cohort
                }
                let address = number(&row["address"]);
                let stable_row = number(&row["row_id"]);
                let prepared = session.prepare_blob_at(session.manifest_sha256, address >> 32,
                    address as u32, stable_row, field_id).await.unwrap();
                assert!(session.stable_rows.get().is_none());
                if row["descriptor"].is_null() {
                    assert!(prepared.is_none());
                    saw_null = true;
                    continue;
                }
                let prepared = prepared.unwrap();
                let selection = prepared.selection();
                assert_eq!(selection.field_id, field_id);
                assert_eq!(selection.stable_row_id, stable_row);
                let requirement = prepared.requirement();
                assert_eq!(requirement.length, number(&row["size"]));
                let expected = match number(&row["descriptor"]["kind"]) {
                    0 => BlobPlacement::Inline,
                    1 => BlobPlacement::Packed,
                    2 => BlobPlacement::Dedicated,
                    4 => BlobPlacement::Managed,
                    5 => BlobPlacement::ManagedWithBase,
                    _ => unreachable!(),
                };
                assert_eq!(requirement.placement, expected);
                placements.push(expected);
                let size = requirement.length;
                let blob = prepared.open().await.unwrap();
                saw_empty |= size == 0;
                let mut cursor = blob.cursor(0..size, 17).await.unwrap();
                let mut hash_value = Sha256::new();
                let mut bytes = 0u64;
                while let Some(chunk) = cursor.next().await.unwrap() {
                    assert!(!chunk.is_empty() && chunk.len() <= 17);
                    bytes += chunk.len() as u64;
                    assert_eq!(cursor.position(), bytes);
                    hash_value.update(chunk);
                }
                assert_eq!(bytes, size);
                assert_eq!(<[u8; 32]>::from(hash_value.finalize()), hash(&row["sha256"]));
                assert!(cursor.next().await.unwrap().is_none());
                let sample: Vec<u8> = serde_json::from_value(row["sample"].clone()).unwrap();
                let read = blob.read_at(number(&row["sample_start"]), sample.len()).await.unwrap();
                assert_eq!(read.as_ref(), sample.as_slice());
                // The actual historical compacted fixture spills the stable
                // row identity into a co-resident carrier; the same selected
                // single-row read is used, not the global lineage index.
                saw_spilled |= fixture["label"] == "managed-after";
            }
        }
        for placement in [BlobPlacement::Inline, BlobPlacement::Packed, BlobPlacement::Dedicated,
            BlobPlacement::Managed, BlobPlacement::ManagedWithBase] {
            assert!(placements.contains(&placement));
        }
        assert!(saw_null && saw_empty && saw_spilled);
    });
}

#[test]
fn native_partition_contract_reads_all_real_history_with_exact_physical_holes_and_c_data() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT");
        let doc: Value = serde_json::from_slice(
            &std::fs::read(root.join("schema-evolution-fixtures.json")).unwrap(),
        )
        .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut saw_hole = false;
        let mut exported_batches = 0;
        for fixture in doc["snapshots"].as_array().unwrap() {
            let session = open(input(&root, fixture, &store).await).await.unwrap();
            let schema = session.schema();
            let schema_sha = legacy_digest(&schema).unwrap();
            let manifest_sha = hash(&fixture["manifest"]["sha256"]);
            let mut columns = schema
                .fields()
                .iter()
                .filter(|field| !matches!(field.data_type(), DataType::Struct(_)))
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>();
            columns.reverse();
            columns.insert(1, ROW_POSITION);
            for fragment in fixture["fragments"].as_array().unwrap() {
                let id = number(&fragment["id"]);
                let physical_rows = number(&fragment["rows"]);
                let mut rows = fixture["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|row| number(&row["_rowaddr"]) >> 32 == id)
                    .collect::<Vec<_>>();
                rows.sort_by_key(|row| number(&row["_rowaddr"]));
                saw_hole |= rows.len() as u64 != physical_rows;
                assert!(session
                    .partition(id, physical_rows + 1, manifest_sha, schema_sha)
                    .is_err());
                assert!(session
                    .partition(id, physical_rows, [0; 32], schema_sha)
                    .is_err());
                assert!(session
                    .partition(id, physical_rows, manifest_sha, [0; 32])
                    .is_err());
                let mut reader = session
                    .partition(id, physical_rows, manifest_sha, schema_sha)
                    .unwrap();
                assert!(reader.set_projection(&["not-an-accepted-field"]).is_err());
                assert!(reader
                    .set_projection(&[ROW_POSITION, ROW_POSITION])
                    .is_err());
                reader.set_projection(&columns).unwrap();
                assert!(reader
                    .next(crate::read::reader_output::MAX_BATCH_ROWS + 1)
                    .await
                    .is_err());
                let mut pairs = Vec::new();
                for request in [1, 2, 0].into_iter().cycle() {
                    let Some(pair) = reader.next(request).await.unwrap() else {
                        break;
                    };
                    pairs.push((request, pair));
                    assert!(reader.set_projection(&columns).is_err());
                }
                assert!(reader.next(7).await.unwrap().is_none());
                drop(reader); // C Data still owns buffers after reader closes.
                let mut position = 0;
                for (request, pair) in pairs {
                    let batch = import(pair);
                    exported_batches += 1;
                    assert!(
                        batch.num_rows() > 0
                            && (request == 0 || batch.num_rows() as u64 <= request)
                    );
                    assert_eq!(
                        batch
                            .schema()
                            .fields()
                            .iter()
                            .map(|f| f.name().as_str())
                            .collect::<Vec<_>>(),
                        columns
                    );
                    for row in 0..batch.num_rows() {
                        let expected = rows[position];
                        position += 1;
                        for (idx, name) in columns.iter().enumerate() {
                            let value = if *name == ROW_POSITION {
                                json!(number(&expected["_rowaddr"]) & u64::from(u32::MAX))
                            } else {
                                expected[*name].clone()
                            };
                            assert_eq!(
                                scalar(batch.column(idx).as_ref(), row),
                                value,
                                "{} field {name}",
                                fixture["label"]
                            );
                        }
                    }
                }
                assert_eq!(position, rows.len());
                // The existing Native metadata projection can read only row
                // positions; it must not load ordinary carrier columns.
                let mut only = session
                    .partition(id, physical_rows, manifest_sha, schema_sha)
                    .unwrap();
                only.set_projection(&[ROW_POSITION]).unwrap();
                let mut actual = Vec::new();
                while let Some(pair) = only.next(1_048_576).await.unwrap() {
                    let batch = import(pair);
                    assert_eq!(batch.num_columns(), 1);
                    let positions = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    actual.extend(positions.values().iter().map(|value| *value as u64));
                }
                assert_eq!(
                    actual,
                    rows.iter()
                        .map(|row| number(&row["_rowaddr"]) & u64::from(u32::MAX))
                        .collect::<Vec<_>>()
                );
            }
        }
        assert!(saw_hole && exported_batches > 40);
    });
}

#[test]
fn native_private_contract_fences_manifest_base_and_failed_stream() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT");
        let doc: Value = serde_json::from_slice(
            &std::fs::read(root.join("schema-evolution-fixtures.json")).unwrap(),
        )
        .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let fixture = &doc["snapshots"][0];
        let mut wrong = input(&root, fixture, &store).await;
        wrong.manifest_sha256[0] ^= 1;
        assert!(open(wrong).await.is_err());
        let mut wrong = input(&root, fixture, &store).await;
        wrong.version += 1;
        assert!(open(wrong).await.is_err());
        let mut wrong = input(&root, fixture, &store).await;
        wrong.dataset_root = Path::from("not-approved");
        assert!(open(wrong).await.is_err());
        let fixture = doc["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["label"] == "stable-clone")
            .unwrap();
        let mut wrong = input(&root, fixture, &store).await;
        let base = wrong.bases.values_mut().next().unwrap();
        base.recorded_uri.push_str("-different");
        assert!(open(wrong).await.is_err());
        // Missing accepted ordinary carrier is never discovered or skipped.
        // This real initial snapshot has inline row IDs (lineage admission
        // does not depend on the ordinary data file). Failure is terminal.
        let fixture = &doc["snapshots"][0];
        let mut absent = input(&root, fixture, &store).await;
        absent.objects.retain(|_, _| false);
        let session = open(absent).await.unwrap();
        let id = number(&fixture["fragments"][0]["id"]);
        let rows = number(&fixture["fragments"][0]["rows"]);
        let mut reader = session
            .partition(
                id,
                rows,
                hash(&fixture["manifest"]["sha256"]),
                legacy_digest(&session.schema()).unwrap(),
            )
            .unwrap();
        reader.set_projection(&["key"]).unwrap();
        assert!(reader.next(1).await.is_err());
        assert!(reader.next(1).await.is_err());
        assert!(reader.set_projection(&[ROW_POSITION]).is_err());
    });
}

#[test]
fn native_private_blob_contract_streams_actual_historical_managed_ranges_and_refuses_external() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT");
        let doc: Value =
            serde_json::from_slice(&std::fs::read(root.join("blob-fixtures.json")).unwrap())
                .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut owned = 0;
        let mut saw_packed_offset = false;
        for fixture in doc.as_array().unwrap() {
            let session = open(input(&root, fixture, &store).await).await.unwrap();
            // A modern semantic schema is not silently converted to the old
            // Native ordinary C Data contract just because it has Struct type.
            assert!(legacy_digest(&session.schema()).is_err());
            assert!(session.blob(u64::MAX, "payload").await.is_err());
            for row in fixture["rows"].as_array().unwrap() {
                let result = session.blob(number(&row["row_id"]), "payload").await;
                if row["descriptor"].is_null() {
                    assert!(result.unwrap().is_none());
                } else if number(&row["descriptor"]["kind"]) == 3 {
                    assert!(result.is_err());
                } else {
                    let blob = result.unwrap().unwrap();
                    assert_eq!(blob.size(), number(&row["size"]));
                    let mut stream = blob.stream_range(0..blob.size(), 17).await.unwrap();
                    let mut bytes = 0;
                    let mut digest = Sha256::new();
                    while let Some(chunk) = stream.try_next().await.unwrap() {
                        assert!(chunk.len() <= 17);
                        bytes += chunk.len() as u64;
                        digest.update(chunk);
                    }
                    assert_eq!(bytes, number(&row["size"]));
                    assert_eq!(<[u8; 32]>::from(digest.finalize()), hash(&row["sha256"]));
                    let start = number(&row["sample_start"]);
                    let sample: Vec<u8> = serde_json::from_value(row["sample"].clone()).unwrap();
                    let end = start + sample.len() as u64;
                    let mut selected = blob.stream_range(start..end, 5).await.unwrap();
                    let mut actual = Vec::new();
                    while let Some(bytes) = selected.try_next().await.unwrap() {
                        assert!(!bytes.is_empty() && bytes.len() <= 5);
                        actual.extend_from_slice(&bytes);
                    }
                    assert_eq!(actual, sample);
                    let size = blob.size();
                    let mut eof = blob.stream_range(size..size, 5).await.unwrap();
                    assert!(eof.try_next().await.unwrap().is_none());
                    assert!(blob.stream_range(size..u64::MAX, 5).await.is_err());
                    assert!(blob.stream_range((size + 1)..size, 5).await.is_err());
                    saw_packed_offset |= number(&row["descriptor"]["kind"]) == 1
                        && number(&row["descriptor"]["position"]) > 0;
                    owned += 1;
                }
            }
        }
        assert_eq!(owned, 20);
        assert!(saw_packed_offset);
    });
}

#[test]
fn native_managed_membership_uses_actual_prepared_manifest_path_tag_and_frozen_bytes() {
    runtime().block_on(async {
        use lance_table::io::commit::write_manifest_file_to_path;
        let root = root("PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT");
        let doc: Value = serde_json::from_slice(
            &std::fs::read(root.join("schema-evolution-fixtures.json")).unwrap(),
        )
        .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let fixture = &doc["snapshots"][0];
        let id = "a".repeat(64);
        let (real, _, _) = load_fixture_scope(&root, fixture, &store).await;
        let legacy_sha = legacy_digest(&Schema::from(&real.schema)).unwrap();
        let mut tagged = real.clone();
        tagged.tag = Some(id.clone());
        let mut accepted = input(&root, fixture, &store).await;
        let path = accepted
            .dataset_root
            .clone()
            .join("_pangrova")
            .join("prepared")
            .join(format!("{id}.manifest"));
        // Actual official table-layer serialization of the historical manifest
        // with the existing Pangrova intent tag, in an isolated memory store.
        // This is not a PostgreSQL acceptance or a newly published Dataset.
        let sdk = LanceStore::memory();
        write_manifest_file_to_path(&sdk, &mut tagged, None, &path, None)
            .await
            .unwrap();
        let receipt = observe(sdk.inner.as_ref(), &path, None).await.unwrap();
        let exact = ExactObject::new(sdk.inner.clone(), receipt, METADATA_BUDGET as usize).unwrap();
        let mut stream = exact.stream_range(0..exact.size(), 4096).await.unwrap();
        let mut digest = Sha256::new();
        while let Some(chunk) = stream.try_next().await.unwrap() {
            digest.update(chunk);
        }
        let sha: [u8; 32] = digest.finalize().into();
        accepted.manifest_sha256 = sha;
        accepted.membership = ReadMembership::CatalogV1 {
            id: id.clone(),
            schema_sha256: legacy_sha,
        };
        accepted.manifest = exact.clone();

        let mut wrong = input(&root, fixture, &store).await;
        wrong.membership = ReadMembership::CatalogV1 {
            id: id.clone(),
            schema_sha256: legacy_sha,
        };
        assert!(open(wrong).await.is_err()); // _versions is never a managed fallback.
        let mut wrong = input(&root, fixture, &store).await;
        wrong.manifest_sha256 = sha;
        wrong.membership = ReadMembership::CatalogV1 {
            id: "b".repeat(64),
            schema_sha256: legacy_sha,
        };
        wrong.manifest = exact;
        assert!(open(wrong).await.is_err());

        let mut wrong = input(&root, fixture, &store).await;
        wrong.manifest_sha256 = sha;
        wrong.manifest = accepted.manifest.clone();
        wrong.membership = ReadMembership::CatalogV1 {
            id: id.clone(),
            schema_sha256: [0; 32],
        };
        assert!(open(wrong).await.is_err());

        let session = open(accepted).await.unwrap();
        let fragment = &fixture["fragments"][0];
        let mut reader = session
            .partition(
                number(&fragment["id"]),
                number(&fragment["rows"]),
                sha,
                legacy_digest(&session.schema()).unwrap(),
            )
            .unwrap();
        reader.set_projection(&["key", ROW_POSITION]).unwrap();
        let first = import(reader.next(1).await.unwrap().unwrap());
        assert_eq!(scalar(first.column(0).as_ref(), 0), json!(0));
        assert_eq!(scalar(first.column(1).as_ref(), 0), json!(0));

        // Same admitted path and digest of a newly produced byte sequence
        // with a different embedded intent tag must still fail.
        let mut wrong_tag = real;
        wrong_tag.tag = Some("b".repeat(64));
        let alternate = LanceStore::memory();
        write_manifest_file_to_path(&alternate, &mut wrong_tag, None, &path, None)
            .await
            .unwrap();
        let receipt = observe(alternate.inner.as_ref(), &path, None)
            .await
            .unwrap();
        let exact =
            ExactObject::new(alternate.inner.clone(), receipt, METADATA_BUDGET as usize).unwrap();
        let mut stream = exact.stream_range(0..exact.size(), 4096).await.unwrap();
        let mut digest = Sha256::new();
        while let Some(chunk) = stream.try_next().await.unwrap() {
            digest.update(chunk);
        }
        let mut wrong = input(&root, fixture, &store).await;
        wrong.manifest = exact;
        wrong.manifest_sha256 = digest.finalize().into();
        wrong.membership = ReadMembership::CatalogV1 {
            id,
            schema_sha256: legacy_sha,
        };
        assert!(open(wrong).await.is_err());
    });
}

#[test]
fn native_private_semantic_membership_reads_actual_blob_snapshot() {
    runtime().block_on(async {
        use lance_table::io::commit::write_manifest_file_to_path;
        let root = root("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT");
        let doc: Value =
            serde_json::from_slice(&std::fs::read(root.join("blob-fixtures.json")).unwrap())
                .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let fixture = doc
            .as_array()
            .unwrap()
            .iter()
            .find(|fixture| fixture["label"] == "managed-before")
            .unwrap();
        let blob_first: Value =
            serde_json::from_slice(&std::fs::read(root.join("blob-first-fixture.json")).unwrap())
                .unwrap();
        for fixture in [fixture, &blob_first] {
            let (mut actual, _, _) = load_fixture_scope(&root, fixture, &store).await;
            let identity = SemanticSchemaIdentityV3::from_arrow(&Schema::from(&actual.schema));
            let id = crate::write::write_identity::hex_digest(&Sha256::digest(fixture["label"].as_str().unwrap().as_bytes()));
            let mut accepted = input(&root, fixture, &store).await;
            let path = accepted
                .dataset_root
                .clone()
                .join("_pangrova")
                .join("prepared")
                .join(format!("{id}.manifest"));
            // Preserve the original SDK schema, fragments, and exact object
            // inventory; serialize the accepted intent-tagged manifest using the
            // official SDK in an isolated store, not an external catalog publish.
            actual.tag = Some(id.clone());
            let sdk = LanceStore::memory();
            write_manifest_file_to_path(&sdk, &mut actual, None, &path, None)
                .await
                .unwrap();
            let receipt = observe(sdk.inner.as_ref(), &path, None).await.unwrap();
            let exact =
                ExactObject::new(sdk.inner.clone(), receipt, METADATA_BUDGET as usize).unwrap();
            let mut stream = exact.stream_range(0..exact.size(), 4096).await.unwrap();
            let mut digest = Sha256::new();
            while let Some(chunk) = stream.try_next().await.unwrap() {
                digest.update(chunk);
            }
            let sha: [u8; 32] = digest.finalize().into();
            // This is the positive Worker bootstrap seam: ordinary official SDK
            // Blob manifest bytes, **no** prior V3 or accepted data-object list.
            // In particular the memory store here contains only that manifest.
            let physical = crate::read::physical_file::physical_shape_digest(&Schema::from(&actual.schema)).unwrap();
            assert_ne!(physical, identity.digest());
            let manifest_only = |shape| SnapshotReadInput {
                membership: ReadMembership::CatalogV1 { id: id.clone(), schema_sha256: shape },
                version: actual.version, manifest_sha256: sha, manifest: exact.clone(),
                dataset_root: accepted.dataset_root.clone(), bases: HashMap::new(), objects: HashMap::new(),
            };
            let (first_page, original_fields, next_id) = SnapshotReadSession::retained_partition_page_with_fields(
                manifest_only(physical), 8 << 20).await.unwrap();
            assert_eq!(next_id, actual.max_allocated_field_id
                .filter(|_| actual.uses_non_reusable_field_ids()).and_then(|id| id.checked_add(1)));
            assert_eq!(first_page.manifest_sha256, sha);
            assert_eq!(first_page.version, actual.version);
            assert_eq!(original_fields.iter().map(|field| (field.field_id, field.name.as_str()))
                .collect::<Vec<_>>(), actual.schema.fields.iter().map(|field| (field.id, field.name.as_str()))
                .collect::<Vec<_>>());
            let fragment = &fixture["files"][0];
            let partition = number(&fragment["fragment"]);
            let count = number(&fragment["rows"]);
            let field = actual.schema.fields.iter().find(|f| f.name == "payload").unwrap().id;
            let ordinary = actual.schema.fields.iter().find(|f| f.name == "key").unwrap().id;
            // First discovery on the same retained manifest (no carriers in
            // the store). Traverse actual SDK fragments with page size one.
            let mut after = None;
            for (i, entry) in fixture["files"].as_array().unwrap().iter().enumerate() {
                let page = SnapshotReadSession::retained_partition_page(manifest_only(physical), after, 1, 8 << 20)
                    .await.unwrap();
                assert_eq!(page.manifest_sha256, sha);
                assert_eq!(page.version, actual.version);
                assert_eq!(page.total_partitions, fixture["files"].as_array().unwrap().len());
                assert_eq!(page.partitions.len(), 1);
                assert_eq!(page.partitions[0].partition_id, number(&entry["fragment"]));
                assert_eq!(page.partitions[0].physical_rows, number(&entry["rows"]));
                assert_eq!(page.partitions[0].visible_rows, Some(number(&entry["rows"])));
                if i + 1 == page.total_partitions { assert!(page.next_partition_id.is_none()); }
                else { assert_eq!(page.next_partition_id, Some(page.partitions[0].partition_id)); }
                after = page.next_partition_id;
            }
            assert!(SnapshotReadSession::retained_partition_page(
                manifest_only(identity.digest()), None, 1, 8 << 20).await.is_err());
            let (observed, needs) = SnapshotReadSession::observe_blob_manifest(
                manifest_only(physical), partition, count, field, 8 << 20,
            ).await.unwrap();
            assert_eq!(observed, identity); // original independently opened official SDK schema
            let carrier = accepted.dataset_root.clone().join("data")
                .join(fragment["files"][0]["path"].as_str().unwrap());
            assert_eq!(needs.len(), 1); // no inline payload, managed sidecar or unselected fragment read
            assert_eq!(needs[0].path, carrier);
            assert!(needs[0].base.is_none());
            for (shape, expected_rows, requested_field) in [
                (identity.digest(), count, field), // V3 never satisfies the V1 shape fence
                (physical, count + 1, field),
                (physical, count, ordinary),
            ] {
                assert!(SnapshotReadSession::observe_blob_manifest(
                    manifest_only(shape), partition, expected_rows, requested_field, 8 << 20,
                ).await.is_err());
            }
            // Passing a matching V1 shape still cannot admit this table to an
            // ordinary legacy row reader. Only the observed V3 goes forward.
            assert!(open(manifest_only(physical)).await.is_err());
            accepted.manifest_sha256 = sha;
            accepted.manifest = exact.clone();
            accepted.membership = ReadMembership::CatalogV3 {
                id: id.clone(),
                schema_identity: observed,
            };
            let mut mismatched = input(&root, fixture, &store).await;
            mismatched.manifest_sha256 = sha;
            mismatched.manifest = exact;
            mismatched.membership = ReadMembership::CatalogV3 {
                id,
                schema_identity: SemanticSchemaIdentityV3::from_digest([0; 32]),
            };
            assert!(open(mismatched).await.is_err());

            let session = open(accepted).await.unwrap();
            assert!(identity.matches(&session.schema()));
            let fragment = &fixture["files"][0];
            let partition_id = number(&fragment["fragment"]);
            let physical_rows = number(&fragment["rows"]);
            let rows = fixture["rows"].as_array().unwrap();
            let row = rows
                .iter()
                .filter(|row| number(&row["address"]) >> 32 == partition_id)
                .min_by_key(|row| number(&row["address"]))
                .unwrap();
            assert!(session
                .partition(partition_id, physical_rows, sha, identity.digest())
                .is_err());
            let mut reader = session
                .partition_v3(partition_id, physical_rows, sha, identity)
                .unwrap();
            assert!(reader.set_projection(&["payload"]).is_err());
            reader.set_projection(&["key", ROW_POSITION]).unwrap();
            let batch = import(reader.next(1).await.unwrap().unwrap());
            assert!(!session.schema().metadata().is_empty());
            assert_eq!(batch.schema().metadata(), session.schema().metadata());
            assert_eq!(
                batch.schema().field(0),
                session.schema().field_with_name("key").unwrap()
            );
            assert_eq!(scalar(batch.column(0).as_ref(), 0), row["key"]);
            assert_eq!(
                scalar(batch.column(1).as_ref(), 0),
                json!(number(&row["address"]) & u64::from(u32::MAX))
            );

            let mut owned = 0;
            for row in rows.iter().filter(|row| {
                !row["descriptor"].is_null()
                    && number(&row["descriptor"]["kind"]) != 3
                    && number(&row["size"]) > 0
            }) {
                let blob = session
                    .blob(number(&row["row_id"]), "payload")
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(blob.size(), number(&row["size"]));
                let mut stream = blob.stream_range(0..blob.size(), 17).await.unwrap();
                let mut digest = Sha256::new();
                let mut bytes = 0;
                while let Some(chunk) = stream.try_next().await.unwrap() {
                    assert!(chunk.len() <= 17);
                    bytes += chunk.len() as u64;
                    digest.update(chunk);
                }
                assert_eq!(bytes, blob.size());
                assert_eq!(<[u8; 32]>::from(digest.finalize()), hash(&row["sha256"]));
                owned += 1;
            }
            assert_eq!(owned, 4);
        }
    });
}

fn partition_fixtures() -> (PathBuf, Value) {
    let root = root("PANGROVA_LANCE_PARTITION_FIXTURE_ROOT");
    let fixtures =
        serde_json::from_slice(&std::fs::read(root.join("partition-fixtures.json")).unwrap())
            .unwrap();
    (root, fixtures)
}

#[test]
fn selected_partition_requirements_follow_projection_and_original_deletion_receipt() {
    runtime().block_on(async {
        let (root, fixtures) = partition_fixtures();
        let fixture = &fixtures.as_array().unwrap()[0];
        assert!(number(&fixture["total_physical_rows"]) > 1_000_000);
        let fragment = &fixture["fragments"][0];
        let id = number(&fragment["id"]);
        let physical_rows = number(&fragment["rows"]);
        let manifest_sha = hash(&fixture["manifest"]["sha256"]);
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let candidate = input(&root, fixture, &store).await;
        let dataset_root = candidate.dataset_root.clone();
        let selected_file = &fragment["files"][0];
        assert_eq!(selected_file["fields"], json!([0]));
        let carrier = dataset_root
            .clone()
            .join("data")
            .join(selected_file["path"].as_str().unwrap());
        let deletion = Path::from_iter(
            dataset_root.parts().chain(
                Path::parse(fragment["deletion"]["path"].as_str().unwrap())
                    .unwrap()
                    .parts(),
            ),
        );
        let session = open(candidate).await.unwrap();
        let schema_sha = legacy_digest(&session.schema()).unwrap();
        let mut reader = session
            .partition(id, physical_rows, manifest_sha, schema_sha)
            .unwrap();
        let expected_bytes = reader.fragment().files[0]
            .file_size_bytes
            .get()
            .map(|size| size.get());
        if let Some(size) = expected_bytes {
            assert_eq!(size, number(&selected_file["size"]));
        }

        reader.set_projection(&[ROW_POSITION]).unwrap();
        let position = reader.required_objects().unwrap();
        assert_eq!(
            position,
            vec![PartitionObjectRequirement {
                base: None,
                path: deletion.clone(),
                expected_bytes: None,
            }]
        );
        reader.set_projection(&["key", ROW_POSITION]).unwrap();
        let required = reader.required_objects().unwrap();
        assert_eq!(required.len(), 2);
        assert!(required.iter().any(|object| object.base.is_none()
            && object.path == carrier
            && object.expected_bytes == expected_bytes));
        assert!(required.contains(&position[0]));

        // Keep only the actual selected keys from the genuine historical
        // receipt fixture. No other carrier or partition is required to read
        // this exact logical projection and its visible physical positions.
        let mut scoped = input(&root, fixture, &store).await;
        scoped.objects.retain(|key, _| {
            required
                .iter()
                .any(|item| key.0 == item.base && key.1 == item.path)
        });
        assert_eq!(scoped.objects.len(), 2);
        let session = open(scoped).await.unwrap();
        let mut reader = session
            .partition(id, physical_rows, manifest_sha, schema_sha)
            .unwrap();
        reader.set_projection(&["key", ROW_POSITION]).unwrap();
        assert_eq!(reader.required_objects().unwrap(), required);
        let expected_schema = session.schema();
        let weak = Arc::downgrade(&session);
        let mut reader = reader.into_exact_selection().unwrap();
        drop(session);
        assert!(weak.upgrade().is_some());
        assert_eq!(
            Schema::try_from(&reader.export_schema().unwrap()).unwrap(),
            expected_schema,
        );
        let batch = import(reader.next(2).await.unwrap().unwrap());
        let expected = fixture["rows"].as_array().unwrap();
        for (row, expected) in expected.iter().take(batch.num_rows()).enumerate() {
            assert_eq!(scalar(batch.column(0).as_ref(), row), expected["key"]);
            assert_eq!(
                scalar(batch.column(1).as_ref(), row),
                json!(number(&expected["_rowaddr"]) & u64::from(u32::MAX))
            );
        }
        drop(reader);
        assert!(weak.upgrade().is_none());
    });
}

#[test]
fn selected_position_only_cursor_uses_original_deletion_receipt_without_data_carriers() {
    runtime().block_on(async {
        let (root, fixtures) = partition_fixtures();
        let fixture = &fixtures.as_array().unwrap()[0];
        let fragment = &fixture["fragments"][0];
        let id = number(&fragment["id"]);
        let physical_rows = number(&fragment["rows"]);
        let manifest_sha = hash(&fixture["manifest"]["sha256"]);
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut scoped = input(&root, fixture, &store).await;
        let deletion = Path::from_iter(
            scoped.dataset_root.parts().chain(
                Path::parse(fragment["deletion"]["path"].as_str().unwrap())
                    .unwrap()
                    .parts(),
            ),
        );
        scoped.objects.retain(|(base, path), _| base.is_none() && *path == deletion);
        assert_eq!(scoped.objects.len(), 1);
        let session = open(scoped).await.unwrap();
        let mut reader = session
            .partition(id, physical_rows, manifest_sha, legacy_digest(&session.schema()).unwrap())
            .unwrap();
        reader.set_projection(&[ROW_POSITION]).unwrap();
        assert_eq!(
            reader.required_objects().unwrap(),
            vec![PartitionObjectRequirement { base: None, path: deletion, expected_bytes: None }]
        );
        let mut reader = reader.into_exact_selection().unwrap();
        let batch = import(reader.next(2).await.unwrap().unwrap());
        let expected = fixture["rows"].as_array().unwrap();
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(batch.num_rows(), 2);
        for (row, expected) in expected.iter().take(batch.num_rows()).enumerate() {
            assert_eq!(
                scalar(batch.column(0).as_ref(), row),
                json!(number(&expected["_rowaddr"]) & u64::from(u32::MAX))
            );
        }
    });
}

// Real official historical Lance files through the existing immutable
// local fixture object receipts. The label here represents only a local
// fixture generation, not an S3/OSS historical version or Native lease.
#[derive(Debug)]
struct LocalJoinedFixtureOwner(ExactObject);

#[async_trait::async_trait]
impl crate::storage::joined_owner::JoinedExactOwner for LocalJoinedFixtureOwner {
    async fn stat(&self) -> object_store::Result<crate::storage::joined_owner::JoinedObjectStat> {
        let actual = self.0.verify().await?;
        Ok(crate::storage::joined_owner::JoinedObjectStat {
            version: "official-local-fixture".to_owned(),
            size: actual.size,
            last_modified_epoch_seconds: actual.last_modified.timestamp(),
            etag: actual.e_tag,
        })
    }

    async fn read_at(&self, offset: u64, mut destination: Vec<u8>) -> object_store::Result<Vec<u8>> {
        let end = offset + destination.len() as u64;
        let mut stream = self.0.stream_range(offset..end, 65_536).await?;
        let mut written = 0;
        while let Some(chunk) = stream.try_next().await? {
            destination[written..written + chunk.len()].copy_from_slice(&chunk);
            written += chunk.len();
        }
        assert_eq!(written, destination.len());
        Ok(destination)
    }
}

async fn joined_fixture_object(task: &Arc<JoinedReadTask>, original: ExactObject) -> ExactObject {
    let source = crate::storage::joined_owner::JoinedReadSource::new(
        task.clone(), Arc::new(LocalJoinedFixtureOwner(original.clone())),
        original.location().clone(), "official-local-fixture".to_owned(), original.size(),
    ).unwrap();
    ExactObject::from_joined(source, crate::storage::joined_owner::JOINED_RANGE_BYTES).await.unwrap()
}

#[test]
fn exact_joined_blob_hydrates_only_actual_descriptor_and_selected_payload() {
    use crate::blob::descriptor::BlobPlacement;
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT");
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("blob-fixtures.json")).unwrap()).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        for (label, kind) in [("default", 0), ("managed-after", 4)] {
            let fixture = document.as_array().unwrap().iter()
                .find(|entry| entry["label"] == label).unwrap();
            let row = fixture["rows"].as_array().unwrap().iter()
                .find(|row| !row["descriptor"].is_null() && number(&row["descriptor"]["kind"]) == kind
                    && number(&row["size"]) > 0).unwrap();
            let task = Arc::new(JoinedReadTask::default());
            let mut scoped = input(&root, fixture, &store).await;
            let mut original_receipts = std::mem::take(&mut scoped.objects);
            scoped.manifest = joined_fixture_object(&task, scoped.manifest).await;
            let manifest_sha256 = scoped.manifest_sha256;
            let mut session = SnapshotReadSession::open_joined(scoped, &task,
                1_048_576, METADATA_BUDGET, MAX_DECODED_BYTES).await.unwrap();
            let field_id = session.manifest.schema.fields.iter()
                .find(|field| field.name == "payload").unwrap().id;
            let address = number(&row["address"]);
            let partition = address >> 32;
            let needed = session.blob_descriptor_requirements(manifest_sha256, partition, field_id).unwrap();
            let mut selected = HashMap::new();
            for required in needed {
                let key = (required.base, required.path);
                let object = original_receipts.remove(&key).unwrap();
                selected.insert(key, joined_fixture_object(&task, object).await);
            }
            session.hydrate_blob_descriptor_receipts(&task, manifest_sha256,
                partition, field_id, selected).unwrap();
            let prepared = session.prepare_blob_at(manifest_sha256, partition,
                address as u32, number(&row["row_id"]), field_id).await.unwrap().unwrap();
            assert!(session.stable_rows.get().is_none());
            let required = prepared.requirement();
            let key = (required.base_id, required.object_path.clone());
            let blob = if kind == 0 {
                assert_eq!(required.placement, BlobPlacement::Inline);
                assert!(session.objects.receipts.contains_key(&key));
                prepared.open_with_joined_task(&task).await.unwrap()
            } else {
                assert_eq!(required.placement, BlobPlacement::Managed);
                assert!(!session.objects.receipts.contains_key(&key));
                let payload = original_receipts.remove(&key).unwrap();
                prepared.open_with_joined_payload(&task, joined_fixture_object(&task, payload).await)
                    .await.unwrap()
            };
            let size = number(&row["size"]);
            assert_eq!(blob.size(), size);
            let sample: Vec<u8> = serde_json::from_value(row["sample"].clone()).unwrap();
            assert_eq!(blob.read_at(number(&row["sample_start"]), sample.len()).await.unwrap().as_ref(),
                sample.as_slice());
            let mut cursor = blob.cursor(0..size, 11).await.unwrap();
            let mut digest = Sha256::new();
            let mut count = 0u64;
            while let Some(bytes) = cursor.next().await.unwrap() {
                assert!(bytes.len() <= 11);
                count += bytes.len() as u64;
                digest.update(bytes);
            }
            assert_eq!(count, size);
            assert_eq!(<[u8; 32]>::from(digest.finalize()), hash(&row["sha256"]));
            drop(cursor);
            drop(blob);
            drop(session);
            task.close().await.unwrap();
        }
    });
}

#[test]
fn owned_joined_selected_cursors_read_historical_files_until_task_closes() {
    runtime().block_on(async {
        let (root, fixtures) = partition_fixtures();
        let fixture = &fixtures.as_array().unwrap()[0];
        let fragment = &fixture["fragments"][0];
        let id = number(&fragment["id"]);
        let physical_rows = number(&fragment["rows"]);
        let manifest_sha = hash(&fixture["manifest"]["sha256"]);
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut scoped = input(&root, fixture, &store).await;
        let dataset_root = scoped.dataset_root.clone();
        let carrier = dataset_root.clone().join("data")
            .join(fragment["files"][0]["path"].as_str().unwrap());
        let deletion = Path::from_iter(dataset_root.parts().chain(
            Path::parse(fragment["deletion"]["path"].as_str().unwrap()).unwrap().parts(),
        ));
        scoped.objects.retain(|(base, path), _| base.is_none() && (*path == carrier || *path == deletion));
        assert_eq!(scoped.objects.len(), 2);
        let task = Arc::new(JoinedReadTask::default());
        scoped.manifest = joined_fixture_object(&task, scoped.manifest).await;
        for object in scoped.objects.values_mut() {
            *object = joined_fixture_object(&task, object.clone()).await;
        }
        let session = SnapshotReadSession::open_joined(
            scoped, &task, 1_048_576, METADATA_BUDGET, METADATA_BUDGET as usize,
        ).await.unwrap();
        let weak = Arc::downgrade(&session);
        let expected_schema = session.schema();
        let schema_sha = legacy_digest(&expected_schema).unwrap();
        // The same native task may own several cursors; dropping one cursor
        // must not accidentally terminate the entire shared read owner.
        let cursor = || {
            let mut reader = session.partition(id, physical_rows, manifest_sha, schema_sha).unwrap();
            reader.set_projection(&["key", ROW_POSITION]).unwrap();
            reader.into_exact_selection().unwrap().with_joined_task(&task).unwrap()
        };
        let mut first = cursor();
        let mut second = cursor();
        drop(session);
        assert!(weak.upgrade().is_some());
        assert_eq!(Schema::try_from(&first.export_schema().unwrap()).unwrap(), expected_schema);
        let batch = import(first.next(2).await.unwrap().unwrap());
        assert_eq!(batch.num_rows(), 2);
        drop(first);
        assert!(weak.upgrade().is_some());
        let other = import(second.next(2).await.unwrap().unwrap());
        assert_eq!(other, batch);
        for (row, expected) in fixture["rows"].as_array().unwrap().iter().take(2).enumerate() {
            assert_eq!(scalar(other.column(0).as_ref(), row), expected["key"]);
            assert_eq!(scalar(other.column(1).as_ref(), row),
                json!(number(&expected["_rowaddr"]) & u64::from(u32::MAX)));
        }
        // Only the actual task owner joins the common task. The cursor
        // retains its admitted exact session until it is released separately.
        task.close().await.unwrap();
        drop(second);
        assert!(weak.upgrade().is_none());
        assert_eq!(batch.num_rows(), 2);
    });
}

#[test]
fn accepted_manifest_pages_follow_official_partition_order_without_reading_rows() {
    runtime().block_on(async {
        let (root, fixtures) = partition_fixtures();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        for fixture in fixtures.as_array().unwrap() {
            let session = open(input(&root, fixture, &store).await).await.unwrap();
            let expected = fixture["all_partitions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|fragment| (number(&fragment["id"]), number(&fragment["rows"])))
                .collect::<Vec<_>>();
            let mut seen = Vec::new();
            let mut after = None;
            for page_size in [1, 2].into_iter().cycle() {
                let page = session.partition_page(after, page_size).unwrap();
                assert_eq!(page.version, number(&fixture["version"]));
                assert_eq!(page.manifest_sha256, hash(&fixture["manifest"]["sha256"]));
                assert_eq!(page.total_partitions, expected.len());
                assert!(page.partitions.len() <= page_size);
                seen.extend(page.partitions);
                let Some(next) = page.next_partition_id else { break };
                assert_eq!(seen.last().unwrap().partition_id, next);
                after = Some(next);
            }
            let coordinates: Vec<_> = seen.iter().map(|p| (p.partition_id, p.physical_rows)).collect();
            assert_eq!(coordinates, expected);
            let selected_id = number(&fixture["fragments"][0]["id"]);
            let selected_rows = fixture["rows"].as_array().unwrap().len() as u64;
            // The actual official fixture can use inline or external
            // deletion storage. If manifest-only proof is possible, compare
            // every reported page against its independent SDK row oracle.
            let mode = seen.first().map(|p| p.visible_rows.is_some()).unwrap_or(false);
            for partition in seen {
                assert_eq!(partition.visible_rows.is_some(), mode);
                if mode {
                    assert_eq!(partition.visible_rows, Some(if partition.partition_id == selected_id {
                        selected_rows
                    } else {
                        partition.physical_rows
                    }));
                }
            }
            assert!(session.stable_rows.get().is_none());
        }
    });
}

#[test]
fn official_index_metadata_pages_are_bound_to_the_accepted_snapshot() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PARTITION_FIXTURE_ROOT");
        let fixtures: Value = serde_json::from_slice(
            &std::fs::read(root.join("index-inventory-fixtures.json")).unwrap(),
        ).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let cases = [(0, vec![]), (1, vec!["key_idx"]),
                     (2, vec!["category_idx", "key_idx"])];
        let older_digest = hash(&fixtures[0]["manifest"]["sha256"]);
        for (index, expected) in cases {
            let fixture = &fixtures[index];
            let digest = hash(&fixture["manifest"]["sha256"]);
            let accepted = input(&root, fixture, &store).await;
            assert!(accepted.objects.keys().all(|(_, path)|
                !path.as_ref().contains("/_indices/")));
            let session = open(accepted).await.unwrap();
            assert!(session.index_inventory.get().is_none());
            let mut names = Vec::new();
            let mut offset = 0;
            loop {
                let page = session.index_inventory_page(digest, offset, 1).await.unwrap();
                assert_eq!(page.version, number(&fixture["version"]));
                assert_eq!(page.manifest_sha256, digest);
                assert_eq!(page.total_segments, expected.len());
                assert!(page.segments.len() <= 1);
                names.extend(page.segments.iter().map(|segment| segment.name.as_str()));
                let Some(next) = page.next_offset else { break };
                offset = next;
            }
            names.sort_unstable();
            assert_eq!(names, expected);
            assert!(session.index_inventory.get().is_some());
            assert!(session.stable_rows.get().is_none());
            if digest != older_digest {
                assert!(session.index_inventory_page(older_digest, 0, 1).await.is_err());
            }
            assert!(session.index_inventory_page(digest, 0, 0).await.is_err());
            assert!(session.index_inventory_page(digest, 0, MAX_INDEX_PAGE_SEGMENTS + 1).await.is_err());
            assert!(session.index_inventory_page(digest, expected.len() + 1, 1).await.is_err());
        }
    });
}

#[test]
fn official_declared_index_files_resolve_their_selected_exact_receipts() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PARTITION_FIXTURE_ROOT");
        let fixtures: Value = serde_json::from_slice(
            &std::fs::read(root.join("index-inventory-fixtures.json")).unwrap(),
        ).unwrap();
        let fixture = &fixtures[2];
        let digest = hash(&fixture["manifest"]["sha256"]);
        let directory = root.join(fixture["root"].as_str().unwrap());
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());

        // Use actual historical SDK manifest declarations to select fixture
        // objects; a provider observation alone cannot generate membership.
        let declarations = open(input(&root, fixture, &store).await).await.unwrap();
        let page = declarations.index_inventory_page(digest, 0, 2).await.unwrap();
        assert_eq!(page.total_segments, 2);
        let mut accepted = input(&root, fixture, &store).await;
        let mut expected = Vec::new();
        for (ordinal, segment) in page.segments.iter().enumerate() {
            assert!(segment.base_id.is_none());
            let files = segment.files.as_ref().expect("SDK-created index declares its file metadata");
            assert!(!files.is_empty());
            let mut segment_paths = Vec::new();
            for file in files {
                let location = Path::from_absolute_path(directory.join("_indices")
                    .join(segment.uuid.to_string()).join(&file.path)).unwrap();
                let observed = observe(store.as_ref(), &location, None).await.unwrap();
                assert_eq!(observed.size, file.size_bytes);
                let exact = ExactObject::new(store.clone(), observed, METADATA_BUDGET as usize).unwrap();
                assert!(accepted.objects.insert((None, location.clone()), exact).is_none());
                segment_paths.push(location);
            }
            assert!(declarations.index_file_page(digest, ordinal, 0, 1).await.is_err());
            expected.push((segment.uuid, segment_paths));
        }

        let session = open(accepted).await.unwrap();
        for (ordinal, (uuid, expected_paths)) in expected.iter().enumerate() {
            let mut offset = 0;
            let mut seen = Vec::new();
            loop {
                let page = session.index_file_page(digest, ordinal, offset, 1)
                    .await.unwrap().unwrap();
                assert_eq!(page.version, number(&fixture["version"]));
                assert_eq!(page.manifest_sha256, digest);
                assert_eq!(page.segment_uuid, *uuid);
                assert_eq!(page.total_declared_files, expected_paths.len());
                assert!(page.files.len() <= 1);
                seen.extend(page.files.iter().map(|receipt| receipt.location().clone()));
                let Some(next) = page.next_offset else { break };
                offset = next;
            }
            assert_eq!(&seen, expected_paths);
        }
        assert!(session.stable_rows.get().is_none());
    });
}

#[cfg(feature = "managed-dataset-abi")]
#[test]
fn exact_selected_sdk_scalar_count_consumes_real_index_receipts() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PARTITION_FIXTURE_ROOT");
        let fixtures: Value = serde_json::from_slice(
            &std::fs::read(root.join("index-inventory-fixtures.json")).unwrap(),
        ).unwrap();
        for fixture_index in [1, 2] {
            let fixture = &fixtures[fixture_index];
            let digest = hash(&fixture["manifest"]["sha256"]);
            let directory = root.join(fixture["root"].as_str().unwrap());
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let declarations = open(input(&root, fixture, &store).await).await.unwrap();
            let page = declarations.index_inventory_page(digest, 0, fixture_index).await.unwrap();
            assert_eq!(page.total_segments, fixture_index);
            let segment = page.segments.iter().find(|item| item.name == "key_idx").unwrap();
            let field_id = segment.fields[0];
            if fixture_index == 2 {
                assert!(page.segments.iter().any(|item| item.name == "category_idx"
                    && !item.fields.contains(&field_id)));
            }
            let mut accepted = input(&root, fixture, &store).await;
            // Test-only observations of actual SDK-declared file locations;
            // the production query consumes already accepted original receipts.
            for file in segment.files.as_ref().unwrap() {
                let location = Path::from_absolute_path(directory.join("_indices")
                    .join(segment.uuid.to_string()).join(&file.path)).unwrap();
                let observed = observe(store.as_ref(), &location, None).await.unwrap();
                assert_eq!(observed.size, file.size_bytes);
                let exact = ExactObject::new(store.clone(), observed, METADATA_BUDGET as usize).unwrap();
                assert!(accepted.objects.insert((None, location), exact).is_none());
            }
            // The unrelated category index is deliberately not part of this
            // original key-only SDK receipt scope, even in the two-index manifest.
            if fixture_index == 2 {
                let category = page.segments.iter().find(|item| item.name == "category_idx").unwrap();
                assert!(category.files.as_ref().unwrap().iter().all(|file| {
                    let location = Path::from_absolute_path(directory.join("_indices")
                        .join(category.uuid.to_string()).join(&file.path)).unwrap();
                    !accepted.objects.contains_key(&(None, location))
                }));
            }
            let exact = open(accepted).await.unwrap();
            // Compare actual direct selected segment results with the independent
            // official flat scanner row-address oracle, including duplicates.
            for key in [42, 123, 456] {
                let mut expected = fixture["index_match_rows"].as_array().unwrap().iter()
                    .filter(|row| row["key"].as_i64() == Some(key))
                    .map(|row| number(&row["_rowaddr"])).collect::<Vec<_>>();
                expected.sort_unstable();
                assert_eq!(exact.count_indexed_i64(digest, field_id, key).await.unwrap(),
                    expected.len() as u64);
                let selected = exact.indexed_i64_addresses(digest, field_id, key).await.unwrap();
                assert_eq!(selected.version, number(&fixture["version"]));
                assert_eq!(selected.manifest_sha256, digest);
                assert_eq!(selected.segment_uuid, segment.uuid);
                let mut actual = Vec::new();
                let mut offset = 0;
                loop {
                    let page = selected.page(digest, offset, 1).unwrap();
                    assert_eq!(page.total_matches, expected.len());
                    assert!(page.addresses.len() <= 1);
                    actual.extend_from_slice(page.addresses);
                    let Some(next) = page.next_offset else { break };
                    offset = next;
                }
                assert_eq!(actual, expected);
                let mut expected_payloads = fixture["index_match_rows"].as_array().unwrap().iter()
                    .filter(|row| row["key"].as_i64() == Some(key))
                    .map(|row| (number(&row["_rowaddr"]), row["payload"].as_i64().unwrap()))
                    .collect::<Vec<_>>();
                expected_payloads.sort_unstable();
                let mut projected = Vec::new();
                let mut offset = 0;
                loop {
                    let page = selected.read_page(digest, offset, 1, &["payload", "key"])
                        .await.unwrap();
                    assert_eq!(page.version, number(&fixture["version"]));
                    assert_eq!(page.manifest_sha256, digest);
                    assert_eq!(page.segment_uuid, segment.uuid);
                    assert_eq!(page.total_matches, expected.len());
                    assert_eq!(page.batch.num_rows(), 1);
                    assert_eq!(page.batch.schema().field(0).name(), "payload");
                    assert_eq!(page.batch.schema().field(1).name(), "key");
                    let payload = page.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    let matched = page.batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                    let actual_addr = page.batch.column(2).as_any().downcast_ref::<arrow_array::UInt64Array>().unwrap();
                    assert_eq!(matched.value(0), key);
                    projected.push((actual_addr.value(0), payload.value(0)));
                    let Some(next) = page.next_offset else { break };
                    offset = next;
                }
                assert_eq!(projected, expected_payloads);
            }
            assert!(exact.stable_rows.get().is_none());
        }
    });
}

#[cfg(feature = "official-candidate")]
#[test]
fn official_scalar_stage_builds_uncommitted_and_reopens_exact_candidate() {
    use crate::table::snapshot::scalar_index_build::ScalarBuildGrant;
    use object_store::ObjectStoreExt;
    runtime().block_on(async {
        let fixtures_root = root("PANGROVA_LANCE_PARTITION_FIXTURE_ROOT").join("stable-btree");
        let fixtures: Value = serde_json::from_slice(
            &std::fs::read(fixtures_root.join("index-inventory-fixtures.json")).unwrap(),
        ).unwrap();
        let fixture = &fixtures[0];
        let copied = IsolatedPartitionCopy::new(&fixtures_root, fixture);
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let sdk_original = open(input(&copied.0, fixture, &store).await).await.unwrap();
        assert!(sdk_original.manifest.uses_stable_row_ids());
        assert!(sdk_original.manifest.index_section.is_none());
        // Construct the independent test-only original managed publication
        // before any admission, using actual official writer/field allocator
        // and the already copied unindexed SDK data. This is not a provider
        // receipt or a public production qualification.
        let mut original = sdk_original.manifest.clone();
        original.activate_non_reusable_field_ids();
        original.writer_feature_flags |= lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;
        let source_intent = "a".repeat(64);
        original.tag = Some(source_intent.clone());
        let source_root = sdk_original.objects.root(None).unwrap().clone();
        let original_path = source_root.clone().join("_pangrova").join("prepared")
            .join(format!("{source_intent}.manifest"));
        let local_sdk = crate::storage::sdk::scoped_lance_store(store.clone());
        lance_table::io::commit::write_manifest_file_to_path(&local_sdk, &mut original, None,
            &original_path, None).await.unwrap();
        let source_bytes = store.get(&original_path).await.unwrap().bytes().await.unwrap();
        let original_sha = <[u8; 32]>::from(Sha256::digest(&source_bytes));
        let schema_sha = legacy_digest(&sdk_original.schema()).unwrap();
        let source_input = SnapshotReadInput {
            membership: ReadMembership::CatalogV1 { id: source_intent, schema_sha256: schema_sha },
            version: original.version, manifest_sha256: original_sha,
            manifest: ExactObject::new(store.clone(),
                observe(store.as_ref(), &original_path, None).await.unwrap(), 65_536).unwrap(),
            dataset_root: source_root.clone(), bases: HashMap::new(),
            objects: sdk_original.objects.receipts.clone(),
        };
        let source = open(source_input).await.unwrap();
        let field = source.manifest.schema.fields.iter().find(|field| field.name == "key").unwrap().id;
        let grant = ScalarBuildGrant {
            rows: 514, field, field_name: "key".to_owned(), index_name: "original_btree".to_owned(),
            index_uuid: uuid::Uuid::new_v4(), transaction_uuid: uuid::Uuid::new_v4(),
            intent: "b".repeat(64), timestamp_nanos: source.manifest.timestamp_nanos + 1,
            output_bytes: 64 * 1024 * 1024, output_objects: 256, metadata_bytes: 8 * 1024 * 1024,
        };
        let mut stage = source.prepare_scalar_index(&grant, &copied.0, None).await.unwrap();
        assert_eq!(stage.rows, 514);
        assert_eq!(stage.index.uuid, grant.index_uuid);
        assert_eq!(stage.frozen.version, source.manifest.version + 1);
        assert_eq!(stage.frozen.source_manifest_sha256, original_sha);
        let mut candidates = source.objects.receipts.clone();
        // Reopen the exact actual closed output in an independent local object
        // owner, with no producer stage retained by the selected read session.
        for file in stage.outputs() {
            let mut chunks = file.chunks().await.unwrap();
            let mut bytes = Vec::new();
            while let Some(chunk) = chunks.try_next().await.unwrap() { bytes.extend_from_slice(&chunk); }
            assert_eq!(bytes.len() as u64, file.size());
            assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), file.sha256);
            let target = Path::from_iter(source_root.parts().chain(Path::parse(&file.relative).unwrap().parts()));
            store.put(&target, bytes.into()).await.unwrap();
            let exact = ExactObject::new(store.clone(),
                observe(store.as_ref(), &target, None).await.unwrap(), 65_536).unwrap();
            assert!(candidates.insert((None, target), exact).is_none());
        }
        let candidate_sha = stage.frozen.candidate_manifest_sha256;
        let candidate_version = stage.frozen.version;
        let transaction_sha = stage.frozen.transaction_sha256;
        let transaction_path = source_root.clone().join("_transactions")
            .join(stage.frozen.transaction_file.as_str());
        store.put(&transaction_path, stage.frozen.transaction_bytes.clone().into()).await.unwrap();
        let transaction = ExactObject::new(store.clone(),
            observe(store.as_ref(), &transaction_path, None).await.unwrap(), 65_536).unwrap();
        let candidate_path = source_root.clone().join("_pangrova").join("prepared")
            .join(format!("{}.manifest", grant.intent));
        store.put(&candidate_path, stage.frozen.manifest_bytes.clone().into()).await.unwrap();
        stage.retire().unwrap();
        drop(stage);
        let candidate = open(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 { id: grant.intent.clone(), schema_sha256: schema_sha },
            version: candidate_version, manifest_sha256: candidate_sha,
            manifest: ExactObject::new(store.clone(),
                observe(store.as_ref(), &candidate_path, None).await.unwrap(), 65_536).unwrap(),
            dataset_root: source_root, bases: HashMap::new(), objects: candidates,
        }).await.unwrap();
        let observed_rows = crate::table::snapshot::scalar_index_build::observe_scalar_candidate(
            &source, &candidate, &transaction, transaction_sha, &grant, None).await.unwrap();
        assert_eq!(observed_rows, grant.rows);
        let result = candidate.indexed_i64_addresses(candidate_sha, field, 42).await.unwrap();
        let page = result.read_page(candidate_sha, 0, 16, &["key", "payload"]).await.unwrap();
        let mut actual = (0..page.batch.num_rows()).map(|row| (
            scalar(page.batch.column(0).as_ref(), row).as_i64().unwrap(),
            scalar(page.batch.column(1).as_ref(), row).as_i64().unwrap(),
        )).collect::<Vec<_>>();
        actual.sort_unstable();
        let mut expected = fixtures[1]["index_match_rows"].as_array().unwrap().iter()
            .filter(|row| row["key"] == 42).map(|row| (42, row["payload"].as_i64().unwrap())).collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(actual, expected);
        assert_eq!(source.manifest.index_section, None);
        assert_eq!(source.manifest.version + 1, candidate.manifest.version);
    });
}

#[cfg(feature = "official-candidate")]
#[test]
fn official_search_stages_reopen_original_vector_and_text_candidates() {
    use crate::table::snapshot::{
        index_query::{official_index_details_sha256, OfficialSearchKind, OfficialSearchQuery},
        scalar_index_build::{observe_official_search_candidate, split_official_create_roster, IndexBuildGrant},
    };
    use object_store::ObjectStoreExt;
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_OFFICIAL_SEARCH_FIXTURE_ROOT");
        let fixture: Value = serde_json::from_slice(
            &std::fs::read(root.join("official-search-source.json")).unwrap(),
        ).unwrap();
        let oracle: Value = serde_json::from_slice(
            &std::fs::read(root.join("official-search-evidence.json")).unwrap(),
        ).unwrap();
        // This is a separate real two-index physical rewrite on a fixture copy.
        // The compacted snapshot receives only exact DATA + original INDEX receipts.
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut indexed_source = oracle["read_snapshots"][0].clone();
        for (path, fact) in oracle["vector"]["members"].as_object().unwrap() {
            indexed_source["objects"].as_array_mut().unwrap().push(json!({
                "base": null, "path": path, "size": fact["size"], "sha256": fact["sha256"],
            }));
        }
        let indexed = open(input(&root, &indexed_source, &store).await).await.unwrap();
        let vector_id = uuid::Uuid::parse_str(oracle["vector"]["segment"].as_str().unwrap()).unwrap();
        let body = i32::try_from(number(&oracle["full_text"]["field_id"])).unwrap();
        let text_kind = OfficialSearchKind::Utf8Bm25SimpleEnglishV15;
        let prior = indexed.require_retained_official_create_source(body, "body_new", text_kind).await.unwrap();
        assert_eq!(prior.uuid, vector_id);
        assert!(indexed.require_retained_official_create_source(
            i32::try_from(number(&oracle["vector"]["field_id"])).unwrap(), "body_new", text_kind,
        ).await.is_err());
        let compacted = open(input(&root, &oracle["compacted_snapshot"], &store).await).await.unwrap();
        let compacted_sha = compacted.manifest_sha256;
        assert_eq!(compacted.manifest.fragments.len(), 1);
        let inventory = compacted.index_inventory_page(compacted_sha, 0, 3).await.unwrap();
        assert_eq!(inventory.segments.len(), 2);
        assert!(inventory.next_offset.is_none());
        let vector_id = uuid::Uuid::parse_str(oracle["vector"]["segment"].as_str().unwrap()).unwrap();
        let text_id = uuid::Uuid::parse_str(oracle["full_text"]["segment"].as_str().unwrap()).unwrap();
        let prior = inventory.segments.iter().find(|segment| segment.uuid == vector_id).unwrap();
        let text_kind = OfficialSearchKind::Utf8Bm25SimpleEnglishV15;
        assert_eq!(split_official_create_roster(
            std::slice::from_ref(prior), inventory.segments, text_id, text_kind,
        ).unwrap().uuid, text_id);
        let mut changed_prior = prior.clone();
        changed_prior.dataset_version += 1;
        assert!(split_official_create_roster(
            &[changed_prior], inventory.segments, text_id, text_kind,
        ).is_err());
        for (kind, key, query, expected) in [
            (OfficialSearchKind::IvfFlatL2 { dimensions: 4 }, "vector",
                OfficialSearchQuery::VectorL2 { values: vec![800.25, 0.0, 0.0, 0.0], k: 4 }, "vector_row_ids"),
            (OfficialSearchKind::Utf8Bm25SimpleEnglishV15, "full_text",
                OfficialSearchQuery::Bm25Match { text: "orchid".to_owned(), limit: 512 }, "full_text_row_ids"),
        ] {
            let proof = &oracle[key];
            let id = uuid::Uuid::parse_str(proof["segment"].as_str().unwrap()).unwrap();
            let field_id = i32::try_from(number(&proof["field_id"])).unwrap();
            let segment = inventory.segments.iter().find(|segment| segment.uuid == id).unwrap();
            assert!(segment.dataset_version < compacted.manifest.version);
            let only_fragment = u32::try_from(compacted.manifest.fragments[0].id).unwrap();
            assert_eq!(segment.fragment_bitmap.as_ref().unwrap().len(), 1);
            assert!(segment.fragment_bitmap.as_ref().unwrap().contains(only_fragment));
            let hit = compacted.query_official_search(compacted_sha, field_id, id, kind, &query).await.unwrap();
            assert_eq!(hit.segment_uuid, id);
            let ids = hit.batch.column_by_name(lance_core::ROW_ID).unwrap()
                .as_any().downcast_ref::<arrow_array::UInt64Array>().unwrap();
            let expected = oracle[expected].as_array().unwrap().iter().map(number).collect::<Vec<_>>();
            if matches!(kind, OfficialSearchKind::IvfFlatL2 { .. }) {
                assert_eq!(ids.values().as_ref(), expected.as_slice());
            } else {
                assert_eq!(ids.values().iter().copied().collect::<HashSet<_>>(),
                    expected.into_iter().collect::<HashSet<_>>());
            }
        }
        let copied = IsolatedPartitionCopy::new(&root, &fixture);
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let sdk_original = open(input(&copied.0, &fixture, &store).await).await.unwrap();
        assert!(sdk_original.manifest.uses_stable_row_ids());
        assert!(sdk_original.manifest.index_section.is_none());
        // Actual SDK DATA plus an independently owned test-only immutable
        // managed manifest. This is not production provider qualification.
        let mut original = sdk_original.manifest.clone();
        original.activate_non_reusable_field_ids();
        original.writer_feature_flags |= lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;
        let source_intent = "a".repeat(64);
        original.tag = Some(source_intent.clone());
        let source_root = sdk_original.objects.root(None).unwrap().clone();
        let original_path = source_root.clone().join("_pangrova").join("prepared")
            .join(format!("{source_intent}.manifest"));
        let local_sdk = crate::storage::sdk::scoped_lance_store(store.clone());
        lance_table::io::commit::write_manifest_file_to_path(&local_sdk, &mut original, None,
            &original_path, None).await.unwrap();
        let source_bytes = store.get(&original_path).await.unwrap().bytes().await.unwrap();
        let source_sha = <[u8; 32]>::from(Sha256::digest(&source_bytes));
        let schema_sha = legacy_digest(&sdk_original.schema()).unwrap();
        let mut source = open(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 { id: source_intent, schema_sha256: schema_sha },
            version: original.version, manifest_sha256: source_sha,
            manifest: ExactObject::new(store.clone(),
                observe(store.as_ref(), &original_path, None).await.unwrap(), 65_536).unwrap(),
            dataset_root: source_root.clone(), bases: HashMap::new(),
            objects: sdk_original.objects.receipts.clone(),
        }).await.unwrap();
        let mut vector_segment = None;
        for (kind, field_name, query, oracle_key) in [
            (OfficialSearchKind::IvfFlatL2 { dimensions: 4 }, "embedding",
                OfficialSearchQuery::VectorL2 { values: vec![800.25, 0.0, 0.0, 0.0], k: 4 }, "vector_row_ids"),
            (OfficialSearchKind::Utf8Bm25SimpleEnglishV15, "body",
                OfficialSearchQuery::Bm25Match { text: "orchid".to_owned(), limit: 512 }, "full_text_row_ids"),
        ] {
            let previous = source.index_inventory_page(source.manifest_sha256, 0, 2).await.unwrap();
            let previous_segments = previous.segments.to_vec();
            assert!(previous.next_offset.is_none());
            let previous_sha = source.manifest_sha256;
            let field_id = source.manifest.schema.fields.iter()
                .find(|field| field.name == field_name).unwrap().id;
            let grant = IndexBuildGrant {
                rows: 512, field: field_id, field_name: field_name.to_owned(),
                index_name: format!("original_{field_name}"), index_uuid: uuid::Uuid::new_v4(),
                transaction_uuid: uuid::Uuid::new_v4(),
                intent: if field_name == "embedding" { "b" } else { "c" }.repeat(64),
                timestamp_nanos: source.manifest.timestamp_nanos + 1,
                output_bytes: 64 * 1024 * 1024, output_objects: 256, metadata_bytes: 8 * 1024 * 1024,
            };
            let mut stage = source.prepare_official_search_index(&grant, kind, &copied.0).await.unwrap();
            assert_eq!(stage.rows, grant.rows);
            assert_eq!(stage.index.uuid, grant.index_uuid);
            assert!(!stage.index.results_are_row_addrs());
            assert_eq!(stage.frozen.source_manifest_sha256, previous_sha);
            let declared = stage.index.files.as_ref().unwrap();
            let expected_roster = declared.iter().map(|member| (
                format!("_indices/{}/{}", grant.index_uuid, member.path), member.size_bytes,
            )).collect::<std::collections::BTreeMap<_, _>>();
            let actual_roster = stage.outputs().iter().map(|member| (
                member.relative.clone(), member.size(),
            )).collect::<std::collections::BTreeMap<_, _>>();
            assert!(!expected_roster.is_empty());
            assert_eq!(expected_roster.len(), declared.len());
            assert_eq!(actual_roster.len(), stage.outputs().len());
            assert_eq!(actual_roster, expected_roster);
            assert_eq!(source.manifest_sha256, previous_sha);
            source.manifest_object.verify().await.unwrap();
            let index_digest = official_index_details_sha256(&stage.index).unwrap();
            let mut candidates = source.objects.receipts.clone();
            for file in stage.outputs() {
                let mut chunks = file.chunks().await.unwrap();
                let mut bytes = Vec::new();
                while let Some(chunk) = chunks.try_next().await.unwrap() { bytes.extend_from_slice(&chunk); }
                assert_eq!(bytes.len() as u64, file.size());
                assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), file.sha256);
                let target = Path::from_iter(source_root.parts().chain(Path::parse(&file.relative).unwrap().parts()));
                store.put(&target, bytes.into()).await.unwrap();
                let exact = ExactObject::new(store.clone(),
                    observe(store.as_ref(), &target, None).await.unwrap(), 65_536).unwrap();
                assert!(candidates.insert((None, target), exact).is_none());
            }
            let candidate_sha = stage.frozen.candidate_manifest_sha256;
            let candidate_version = stage.frozen.version;
            let transaction_sha = stage.frozen.transaction_sha256;
            let transaction_path = source_root.clone().join("_transactions").join(stage.frozen.transaction_file.as_str());
            store.put(&transaction_path, stage.frozen.transaction_bytes.clone().into()).await.unwrap();
            let transaction = ExactObject::new(store.clone(),
                observe(store.as_ref(), &transaction_path, None).await.unwrap(), 65_536).unwrap();
            let candidate_path = source_root.clone().join("_pangrova").join("prepared")
                .join(format!("{}.manifest", grant.intent));
            store.put(&candidate_path, stage.frozen.manifest_bytes.clone().into()).await.unwrap();
            stage.retire().unwrap();
            drop(stage);
            let candidate = open(SnapshotReadInput {
                membership: ReadMembership::CatalogV1 { id: grant.intent.clone(), schema_sha256: schema_sha },
                version: candidate_version, manifest_sha256: candidate_sha,
                manifest: ExactObject::new(store.clone(),
                    observe(store.as_ref(), &candidate_path, None).await.unwrap(), 65_536).unwrap(),
                dataset_root: source_root.clone(), bases: HashMap::new(), objects: candidates,
            }).await.unwrap();
            let observed = observe_official_search_candidate(
                &source, &candidate, &transaction, transaction_sha, &grant, kind,
            ).await.unwrap();
            assert_eq!(observed, grant.rows);
            let inventory = candidate.index_inventory_page(candidate_sha, 0, 2).await.unwrap();
            assert_eq!(inventory.segments.len(), previous_segments.len() + 1);
            assert!(previous_segments.iter().all(|prior| inventory.segments.contains(prior)));
            let new = inventory.segments.iter().find(|segment| segment.uuid == grant.index_uuid).unwrap();
            assert_eq!(official_index_details_sha256(new).unwrap(), index_digest);
            let actual = candidate.query_official_search(candidate_sha, field_id, grant.index_uuid, kind, &query)
                .await.unwrap();
            assert_eq!(actual.segment_uuid, grant.index_uuid);
            let ids = actual.batch.column_by_name(lance_core::ROW_ID).unwrap()
                .as_any().downcast_ref::<arrow_array::UInt64Array>().unwrap();
            let expected = oracle[oracle_key].as_array().unwrap().iter().map(number).collect::<Vec<_>>();
            if matches!(kind, OfficialSearchKind::IvfFlatL2 { .. }) {
                assert_eq!(ids.values().as_ref(), expected.as_slice());
                vector_segment = Some((field_id, grant.index_uuid));
            } else {
                assert_eq!(ids.values().iter().copied().collect::<HashSet<_>>(),
                    expected.into_iter().collect::<HashSet<_>>());
            }
            assert_eq!(source.manifest.version + 1, candidate.manifest.version);
            assert_eq!(candidate.manifest.writer_feature_flags, source.manifest.writer_feature_flags);
            source = candidate;
        }
        let (vector_field, vector_id) = vector_segment.unwrap();
        let vector = source.query_official_search(source.manifest_sha256, vector_field, vector_id,
            OfficialSearchKind::IvfFlatL2 { dimensions: 4 },
            &OfficialSearchQuery::VectorL2 { values: vec![800.25, 0.0, 0.0, 0.0], k: 4 },
        ).await.unwrap();
        assert_eq!(vector.segment_uuid, vector_id);
        let ids = vector.batch.column_by_name(lance_core::ROW_ID).unwrap()
            .as_any().downcast_ref::<arrow_array::UInt64Array>().unwrap();
        let expected = oracle["vector_row_ids"].as_array().unwrap().iter().map(number).collect::<Vec<_>>();
        assert_eq!(ids.values().as_ref(), expected.as_slice());
        assert_eq!(store.get(&original_path).await.unwrap().bytes().await.unwrap(), source_bytes);
    });
}

#[cfg(feature = "managed-dataset-abi")]
#[test]
fn exact_selected_sdk_stable_scalar_preserves_original_identity() {
    runtime().block_on(async {
        let fixtures_root = root("PANGROVA_LANCE_PARTITION_FIXTURE_ROOT");
        for kind in ["stable-btree", "stable-bitmap"] {
            let root = fixtures_root.join(kind);
            let fixtures: Value = serde_json::from_slice(
                &std::fs::read(root.join("index-inventory-fixtures.json")).unwrap(),
            ).unwrap();
            for fixture in [&fixtures[1], &fixtures[2]] {
                let digest = hash(&fixture["manifest"]["sha256"]);
                let directory = root.join(fixture["root"].as_str().unwrap());
                let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
                let declarations = open(input(&root, fixture, &store).await).await.unwrap();
                assert!(declarations.manifest.uses_stable_row_ids());
                let page = declarations.index_inventory_page(digest, 0, 2).await.unwrap();
                let segment = page.segments.iter().find(|item| item.name == "key_idx").unwrap();
                let field_id = segment.fields[0];
                let mut manifest_only = input(&root, fixture, &store).await;
                manifest_only.objects.clear();
                let planned = open(manifest_only).await.unwrap();
                planned.require_scalar_projection(&["payload", "key"]).unwrap();
                let requirements = planned.plan_indexed_i64(digest, field_id).await.unwrap();
                assert_eq!(requirements.segment_uuid, segment.uuid);
                assert_eq!(requirements.rows, 514);
                let original = input(&root, fixture, &store).await;
                assert_eq!(requirements.objects.len(), original.objects.len() + segment.files.as_ref().unwrap().len());
                let mut accepted = original;
                for file in segment.files.as_ref().unwrap() {
                    let location = Path::from_absolute_path(directory.join("_indices")
                        .join(segment.uuid.to_string()).join(&file.path)).unwrap();
                    let observed = observe(store.as_ref(), &location, None).await.unwrap();
                    assert_eq!(observed.size, file.size_bytes);
                    let exact = ExactObject::new(store.clone(), observed, METADATA_BUDGET as usize).unwrap();
                    assert!(accepted.objects.insert((None, location), exact).is_none());
                }
                let exact = open(accepted).await.unwrap();
                let all_rows = fixture["index_match_rows"].as_array().unwrap();
                assert!(all_rows.iter().any(|row| number(&row["_rowid"]) != number(&row["_rowaddr"])));
                // Independent SDK flat read from the original pre-index
                // version establishes both stable IDs and physical addresses.
                for key in [42, 123, 456, -1] {
                    let mut expected = all_rows.iter().filter(|row| row["key"].as_i64() == Some(key))
                        .map(|row| (number(&row["_rowaddr"]), number(&row["_rowid"]),
                            row["payload"].as_i64().unwrap())).collect::<Vec<_>>();
                    expected.sort_unstable();
                    assert_eq!(exact.count_indexed_i64(digest, field_id, key).await.unwrap(), expected.len() as u64);
                    let selected = exact.indexed_i64_addresses(digest, field_id, key).await.unwrap();
                    assert_eq!(selected.segment_uuid, segment.uuid);
                    let mut offset = 0;
                    let mut actual = Vec::new();
                    loop {
                        let identity = selected.page(digest, offset, 1).unwrap();
                        let values = selected.read_page(digest, offset, 1, &["payload", "key"]).await.unwrap();
                        assert_eq!(identity.total_matches, expected.len());
                        assert_eq!(values.total_matches, expected.len());
                        assert_eq!(identity.next_offset, values.next_offset);
                        let ids = identity.stable_row_ids.unwrap();
                        assert_eq!(ids.len(), values.batch.num_rows());
                        let payload = values.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                        let keys = values.batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                        let addresses = values.batch.column(2).as_any().downcast_ref::<arrow_array::UInt64Array>().unwrap();
                        for row in 0..ids.len() {
                            assert_eq!(identity.addresses[row], addresses.value(row));
                            assert_eq!(keys.value(row), key);
                            actual.push((addresses.value(row), ids[row], payload.value(row)));
                        }
                        let Some(next) = identity.next_offset else { break; };
                        offset = next;
                    }
                    assert_eq!(actual, expected);
                }
            }
        }
    });
    #[cfg(feature = "qualification")]
    use super::index_query::exact_multi_scalar_sdk_tests;
    exact_multi_scalar_sdk_tests::exact_scalar_plan_and_sdk_consume_two_and_three_original_contributors();
}

#[test]
fn actual_large_snapshot_uses_only_selected_partition_visibility_and_reuses_carriers() {
    runtime().block_on(async {
        let (root, fixtures) = partition_fixtures();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        for fixture in fixtures.as_array().unwrap() {
            let selected = &fixture["fragments"][0];
            let id = number(&selected["id"]);
            let physical_rows = number(&selected["rows"]);
            let total = number(&fixture["total_physical_rows"]);
            assert!(total > physical_rows);
            if fixture["stable"] == true {
                assert!(total > crate::read::row_lineage::MAX_STABLE_SCOPE_ROWS);
            }
            // Positive inventory contains only this actual partition's file
            // and deletion receipts, not any unselected partition/lineage.
            let accepted = input(&root, fixture, &store).await;
            assert_eq!(
                accepted.objects.len(),
                fixture["objects"].as_array().unwrap().len()
            );
            let session = SnapshotReadSession::open(
                accepted,
                physical_rows,
                METADATA_BUDGET,
                METADATA_BUDGET as usize,
            )
            .await
            .unwrap();
            assert_eq!(
                session.manifest.uses_stable_row_ids(),
                fixture["stable"].as_bool().unwrap()
            );
            assert!(session.stable_rows.get().is_none());
            let manifest_sha = hash(&fixture["manifest"]["sha256"]);
            let schema_sha = legacy_digest(&session.schema()).unwrap();
            for other in fixture["all_partitions"].as_array().unwrap() {
                if number(&other["id"]) != id {
                    // The read-unit budget applies to the selected physical
                    // partition, never the table or an unrelated fragment.
                    assert!(number(&other["rows"]) > physical_rows);
                    assert!(session
                        .partition(
                            number(&other["id"]),
                            number(&other["rows"]),
                            manifest_sha,
                            schema_sha
                        )
                        .is_err());
                }
            }

            let mut columns = fixture["columns"]
                .as_array()
                .unwrap()
                .iter()
                .map(|column| column.as_str().unwrap())
                .collect::<Vec<_>>();
            columns.reverse();
            columns.insert(1, ROW_POSITION);
            let mut reader = session
                .partition(id, physical_rows, manifest_sha, schema_sha)
                .unwrap();
            reader.set_projection(&columns).unwrap();
            assert_eq!(reader.metadata.remaining(), METADATA_BUDGET);
            let mut expected = fixture["rows"]
                .as_array()
                .unwrap()
                .iter()
                .collect::<Vec<_>>();
            expected.sort_by_key(|row| number(&row["_rowaddr"]));
            let mut observed = 0;
            let mut remaining_after_open = None;
            let mut pages = 0;
            for request in [257, 4096, 0, 1024].into_iter().cycle() {
                let Some(pair) = reader.next(request).await.unwrap() else {
                    break;
                };
                let batch = import(pair);
                pages += 1;
                assert_eq!(
                    reader
                        .projection
                        .as_ref()
                        .unwrap()
                        .ordinary
                        .as_ref()
                        .unwrap()
                        .carrier_count(),
                    selected["files"].as_array().unwrap().len()
                );
                let remaining = reader.metadata.remaining();
                if let Some(after_open) = remaining_after_open {
                    assert_eq!(
                        remaining, after_open,
                        "SDK metadata must not reopen for later pages"
                    );
                } else {
                    assert!(remaining < METADATA_BUDGET);
                    remaining_after_open = Some(remaining);
                }
                assert!(batch.num_rows() > 0 && batch.num_rows() <= PAGE_ROWS);
                for row in 0..batch.num_rows() {
                    let expected = expected[observed];
                    observed += 1;
                    for (index, name) in columns.iter().enumerate() {
                        let wanted = if *name == ROW_POSITION {
                            json!(number(&expected["_rowaddr"]) & u64::from(u32::MAX))
                        } else {
                            expected[*name].clone()
                        };
                        assert_eq!(scalar(batch.column(index).as_ref(), row), wanted);
                    }
                }
                assert!(session.stable_rows.get().is_none());
            }
            assert_eq!(observed, expected.len());
            assert!(pages >= 3);
            assert!(reader.next(1).await.unwrap().is_none());
            assert_eq!(reader.metadata.remaining(), remaining_after_open.unwrap());
            println!(
                "Official SDK {}: {observed}/{physical_rows} visible physical rows in {pages} pages, {} metadata bytes once, {} selected exact receipts of {total} table physical rows",
                fixture["label"],
                METADATA_BUDGET - reader.metadata.remaining(),
                fixture["objects"].as_array().unwrap().len(),
            );
            drop(reader);
            // An explicit global stable-ID lookup cannot misuse the ordinary
            // partition scan as evidence of a unique logical stable ID.
            let error = session.blob(0, "key").await.err().unwrap().to_string();
            if fixture["stable"] == true {
                assert!(error.contains("Stable-row index exceeds"), "{error}");
            } else {
                assert!(
                    error.contains("Unsupported or unbounded stable row scope"),
                    "{error}"
                );
            }
            assert!(session.stable_rows.get().is_none());

            let mut position_only = input(&root, fixture, &store).await;
            let deletion = selected["deletion"]["path"].as_str().unwrap();
            position_only
                .objects
                .retain(|(_, path), _| path.as_ref().ends_with(deletion));
            assert_eq!(position_only.objects.len(), 1);
            let only = SnapshotReadSession::open(
                position_only,
                physical_rows,
                METADATA_BUDGET,
                METADATA_BUDGET as usize,
            )
            .await
            .unwrap();
            let mut reader = only
                .partition(id, physical_rows, manifest_sha, schema_sha)
                .unwrap();
            reader.set_projection(&[ROW_POSITION]).unwrap();
            let mut positions = Vec::new();
            while let Some(pair) = reader.next(4096).await.unwrap() {
                let batch = import(pair);
                assert!(reader.projection.as_ref().unwrap().ordinary.is_none());
                let offsets = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                positions.extend(offsets.values().iter().map(|value| *value as u64));
            }
            assert_eq!(
                positions,
                expected
                    .iter()
                    .map(|row| number(&row["_rowaddr"]) & u64::from(u32::MAX))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                METADATA_BUDGET - reader.metadata.remaining(),
                number(&selected["deletion"]["size"])
            );
        }
    });
}

struct IsolatedPartitionCopy(PathBuf);
impl Drop for IsolatedPartitionCopy {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            if !std::thread::panicking() {
                panic!("Failed to clean independent partition fixture: {error}");
            }
        }
    }
}

impl IsolatedPartitionCopy {
    fn new(root: &FsPath, fixture: &Value) -> Self {
        let path = std::env::temp_dir().join(format!(
            "pangrova-partition-reader-{}",
            uuid::Uuid::new_v4()
        ));
        let directory = fixture["root"].as_str().unwrap();
        let source = root.join(directory);
        let target = path.join(directory);
        for entry in
            std::iter::once(&fixture["manifest"]).chain(fixture["objects"].as_array().unwrap())
        {
            assert!(entry["base"].is_null());
            let key = entry["path"].as_str().unwrap();
            let destination = target.join(key);
            std::fs::create_dir_all(destination.parent().unwrap()).unwrap();
            std::fs::copy(source.join(key), destination).unwrap();
        }
        Self(path)
    }

    fn replace_same_size(&self, fixture: &Value, key: &str) {
        let file = self.0.join(fixture["root"].as_str().unwrap()).join(key);
        let mut bytes = std::fs::read(&file).unwrap();
        bytes[0] ^= 1;
        let replacement = file.with_extension("replacement");
        std::fs::write(&replacement, &bytes).unwrap();
        std::fs::rename(replacement, &file).unwrap();
        assert_eq!(std::fs::metadata(file).unwrap().len(), bytes.len() as u64);
    }
}

#[test]
fn reused_partition_reader_rejects_replaced_exact_manifest_deletion_or_carrier() {
    runtime().block_on(async {
        let (root, fixtures) = partition_fixtures();
        let fixture = &fixtures.as_array().unwrap()[0];
        let selected = &fixture["fragments"][0];
        let id = number(&selected["id"]);
        let physical_rows = number(&selected["rows"]);
        let manifest_sha = hash(&fixture["manifest"]["sha256"]);
        let file = selected["files"][0]["path"].as_str().unwrap();
        for key in [
            fixture["manifest"]["path"].as_str().unwrap().to_owned(),
            selected["deletion"]["path"].as_str().unwrap().to_owned(),
            format!("data/{file}"),
        ] {
            // Each test owns a fresh copy; the actual official corpus is not
            // modified while other fixtures run concurrently.
            let copied = IsolatedPartitionCopy::new(&root, fixture);
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let session = SnapshotReadSession::open(
                input(&copied.0, fixture, &store).await,
                physical_rows,
                METADATA_BUDGET,
                METADATA_BUDGET as usize,
            )
            .await
            .unwrap();
            let mut reader = session
                .partition(
                    id,
                    physical_rows,
                    manifest_sha,
                    legacy_digest(&session.schema()).unwrap(),
                )
                .unwrap();
            reader
                .set_projection(&["key", "derived", ROW_POSITION])
                .unwrap();
            assert_eq!(import(reader.next(2).await.unwrap().unwrap()).num_rows(), 2);
            copied.replace_same_size(fixture, &key);
            assert!(
                reader.next(2).await.is_err(),
                "reused reader followed replaced {key}"
            );
            assert!(reader.next(2).await.is_err(), "failed reader resumed");
        }
    });
}

#[test]
fn partition_page_cannot_move_to_another_fragment_or_receipt_admission() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT");
        let doc: Value = serde_json::from_slice(
            &std::fs::read(root.join("schema-evolution-fixtures.json")).unwrap(),
        )
        .unwrap();
        let fixture = &doc["snapshots"][0];
        let first_fragment = &fixture["fragments"][0];
        let second_fragment = &fixture["fragments"][1];
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let first_session = open(input(&root, fixture, &store).await).await.unwrap();
        let other_admission = open(input(&root, fixture, &store).await).await.unwrap();
        assert_eq!(
            first_session.manifest_sha256,
            other_admission.manifest_sha256
        );
        let manifest_sha = first_session.manifest_sha256;
        let schema_sha = legacy_digest(&first_session.schema()).unwrap();
        let mut first = first_session
            .partition(
                number(&first_fragment["id"]),
                number(&first_fragment["rows"]),
                manifest_sha,
                schema_sha,
            )
            .unwrap();
        let mut second = first_session
            .partition(
                number(&second_fragment["id"]),
                number(&second_fragment["rows"]),
                manifest_sha,
                schema_sha,
            )
            .unwrap();
        let mut other = other_admission
            .partition(
                number(&first_fragment["id"]),
                number(&first_fragment["rows"]),
                manifest_sha,
                schema_sha,
            )
            .unwrap();
        for reader in [&mut first, &mut second, &mut other] {
            reader.set_projection(&["key"]).unwrap();
            assert!(reader.next(1).await.unwrap().is_some());
        }
        let page = first.visibility.as_ref().unwrap().page(0, 1).await.unwrap();
        let correct = first
            .projection
            .as_ref()
            .unwrap()
            .ordinary
            .as_ref()
            .unwrap();
        assert_eq!(
            correct
                .read_ordered(&page, METADATA_BUDGET as usize)
                .await
                .unwrap()
                .num_rows(),
            1
        );
        let wrong_partition = second
            .projection
            .as_ref()
            .unwrap()
            .ordinary
            .as_ref()
            .unwrap();
        assert!(wrong_partition
            .read_ordered(&page, METADATA_BUDGET as usize)
            .await
            .is_err());
        let wrong_admission = other
            .projection
            .as_ref()
            .unwrap()
            .ordinary
            .as_ref()
            .unwrap();
        assert!(wrong_admission
            .read_ordered(&page, METADATA_BUDGET as usize)
            .await
            .is_err());
    });
}


/// Independently written and mutated SDK fragment. Compare the complete
/// Arrow C Data position stream to the official scanner, without collecting
/// the large partition on either side.
#[test]
fn sparse_deletions_in_large_fragment_match_official_position_stream() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PARTITION_FIXTURE_ROOT");
        let fixture: Value = serde_json::from_slice(
            &std::fs::read(root.join("large-visible-offsets.json")).unwrap(),
        ).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let frag = &fixture["fragments"][0];
        let rows = number(&frag["rows"]);
        assert!(rows > crate::read::row_lineage::MAX_STABLE_SCOPE_ROWS);
        let session = SnapshotReadSession::open(input(&root, &fixture, &store).await,
            rows, METADATA_BUDGET, METADATA_BUDGET as usize).await.unwrap();
        let mut reader = session.partition(number(&frag["id"]), rows,
            hash(&fixture["manifest"]["sha256"]), legacy_digest(&session.schema()).unwrap()).unwrap();
        reader.set_projection(&[ROW_POSITION]).unwrap();
        let mut digest = Sha256::new();
        let mut count = 0u64;
        while let Some(pair) = reader.next(4096).await.unwrap() {
            let batch = import(pair);
            assert!((1..=4096).contains(&batch.num_rows()));
            let positions = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for pos in positions.values() {
                digest.update(pos.to_le_bytes());
            }
            count += batch.num_rows() as u64;
        }
        assert_eq!(count, number(&fixture["visible_count"]));
        assert_eq!(<[u8; 32]>::from(digest.finalize()), hash(&fixture["visible_sha256"]));
        assert!(session.stable_rows.get().is_none());
    });
}


#[test]
fn retained_blob_survives_peer_row_deletion_and_streams_over_64_mib() {
    runtime().block_on(async {
        let root = root("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT");
        let fixture: Value = serde_json::from_slice(
            &std::fs::read(root.join("deleted-peer-large-blob.json")).unwrap(),
        ).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let session = open(input(&root, &fixture, &store).await).await.unwrap();
        let field_id = session.manifest.schema.fields.iter().find(|field| field.name == "payload").unwrap().id;
        let address = number(&fixture["address"]);
        let blob = session.prepare_blob_at(session.manifest_sha256, address >> 32, address as u32,
            number(&fixture["row_id"]), field_id).await.unwrap().unwrap().open().await.unwrap();
        assert!(session.stable_rows.get().is_none());
        assert!(blob.size() > 64 * 1024 * 1024);
        assert_eq!(blob.size(), number(&fixture["payload_bytes"]));
        const CHUNK: usize = 64 * 1024;
        let mut stream = blob.cursor(0..blob.size(), CHUNK).await.unwrap();
        drop(blob);
        drop(session);
        let mut digest = Sha256::new();
        let mut total = 0u64;
        while let Some(bytes) = stream.next().await.unwrap() {
            assert!(!bytes.is_empty() && bytes.len() <= CHUNK);
            total += bytes.len() as u64;
            digest.update(bytes);
        }
        assert_eq!(total, number(&fixture["payload_bytes"]));
        assert_eq!(<[u8; 32]>::from(digest.finalize()), hash(&fixture["payload_sha256"]));
    });
}
