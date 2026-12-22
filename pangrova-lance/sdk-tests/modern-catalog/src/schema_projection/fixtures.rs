use super::*;
use crate::{
    qualification::fixture_scope::{load_fixture_scope, number},
    read::row_lineage::StableRowScope,
};
use arrow_array::{Array, Int32Array, Int64Array, StringArray, StructArray};
use arrow_schema::{DataType, Field as ArrowField};
use object_store::{local::LocalFileSystem, ObjectStore};
use serde_json::{json, Value};
use std::path::PathBuf;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}
fn root() -> PathBuf {
    PathBuf::from(
        std::env::var("PANGROVA_LANCE_SCHEMA_FIXTURE_ROOT")
            .expect("Generate official schema evolution fixtures first"),
    )
}
fn compare_field(field: &Field, expected: &Value) {
    assert_eq!(field.name, expected["name"].as_str().unwrap());
    assert_eq!(field.id as u64, number(&expected["id"]));
    assert_eq!(field.nullable, expected["nullable"].as_bool().unwrap());
    match expected["type"].as_str().unwrap() {
        "i32" => assert_eq!(field.data_type(), DataType::Int32),
        "i64" => assert_eq!(field.data_type(), DataType::Int64),
        "utf8" => assert_eq!(field.data_type(), DataType::Utf8),
        "struct" => assert!(matches!(field.data_type(), DataType::Struct(_))),
        other => panic!("Unqualified fixture field type {other}"),
    }
    let children = expected["children"].as_array().unwrap();
    assert_eq!(children.len(), field.children.len());
    for (child, wanted) in field.children.iter().zip(children) {
        compare_field(child, wanted);
    }
}
fn value(array: &dyn Array, row: usize) -> Value {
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
        DataType::Struct(fields) => {
            let array = array.as_any().downcast_ref::<StructArray>().unwrap();
            Value::Object(
                fields
                    .iter()
                    .enumerate()
                    .map(|(position, field)| {
                        (
                            field.name().clone(),
                            value(array.column(position).as_ref(), row),
                        )
                    })
                    .collect(),
            )
        }
        other => panic!("Unqualified fixture array {other:?}"),
    }
}

#[test]
fn actual_historical_schema_evolution_and_visible_scatter_follow_field_ids_not_names_or_positions()
{
    runtime().block_on(async {
        let root = root();
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("schema-evolution-fixtures.json")).unwrap(),
        )
        .unwrap();
        let snapshots = document["snapshots"].as_array().unwrap();
        assert_eq!(snapshots.len(), 21);
        let rejected = document["rejected"].as_array().unwrap();
        for operation in [
            "persisted-reorder",
            "lossy-downcast",
            "cross-family-cast",
            "v2.0-null-struct-parent",
            "grammar-2.0-nested-split-full-projection",
        ] {
            assert!(rejected
                .iter()
                .any(|entry| entry["operation"] == operation && entry["error"].is_string()));
        }
        let reorder = rejected
            .iter()
            .find(|entry| entry["operation"] == "persisted-reorder")
            .unwrap();
        assert_ne!(reorder["wanted_ids"], reorder["actual_conversion_ids"]);
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut history = HashMap::<String, HashMap<u64, Value>>::new();
        let mut field_history = HashMap::<String, HashMap<String, i32>>::new();
        let mut initial_row = None;
        let mut tombstone_seen = false;
        for snapshot in snapshots {
            let label = snapshot["label"].as_str().unwrap();
            let (manifest, objects, _) = load_fixture_scope(&root, snapshot, &store).await;
            let fields = snapshot["schema"].as_array().unwrap();
            assert_eq!(manifest.schema.fields.len(), fields.len());
            for (field, wanted) in manifest.schema.fields.iter().zip(fields) {
                compare_field(field, wanted);
            }
            field_history.insert(
                label.to_owned(),
                manifest
                    .schema
                    .fields
                    .iter()
                    .map(|field| (field.name.clone(), field.id))
                    .collect(),
            );
            for expected in snapshot["fragments"].as_array().unwrap() {
                let fragment = manifest
                    .fragments
                    .iter()
                    .find(|f| f.id == number(&expected["id"]))
                    .unwrap();
                assert_eq!(
                    fragment.physical_rows,
                    Some(number(&expected["rows"]) as usize)
                );
                for (file, expected) in fragment
                    .files
                    .iter()
                    .zip(expected["files"].as_array().unwrap())
                {
                    assert_eq!(file.path, expected["path"].as_str().unwrap());
                    assert_eq!(
                        file.fields.as_ref(),
                        expected["fields"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|v| v.as_i64().unwrap() as i32)
                            .collect::<Vec<_>>()
                    );
                    assert_eq!(
                        file.column_indices.as_ref(),
                        expected["column_indices"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|v| v.as_i64().unwrap() as i32)
                            .collect::<Vec<_>>()
                    );
                    if file.fields.contains(&-2) {
                        tombstone_seen = true;
                        assert!(!physical_field_map(file).unwrap().contains_key(&-2));
                    }
                }
            }
            // Check the same official projection rule against each real
            // historical fragment, independently of the optimized planner.
            // This includes nullable absent columns, old dropped/re-added
            // names, sidecars, and intentional partial nested rejection.
            for fragment in manifest.fragments.iter() {
                for field in manifest.schema.fields.iter().filter(|field| ordinary_field(field)) {
                    let projection = select_schema(&manifest, &[field.name.as_str()]).unwrap();
                    let owners = fragment.files.iter().enumerate().filter_map(|(index, file)| {
                        let physical = file.schema(&manifest.schema);
                        physical.fields.into_iter().find(|physical| physical.id == field.id)
                            .map(|physical| (index, physical))
                    }).collect::<Vec<_>>();
                    let actual = projected_file_indices(&manifest, fragment, &projection);
                    match owners.as_slice() {
                        [(index, physical)] if physical == field => {
                            assert_eq!(actual.unwrap(), vec![*index], "{label} field {}", field.name);
                        }
                        [] if field.nullable && field.children.is_empty()
                            && !fragment.files.iter().any(|file| file.fields.contains(&field.id)) => {
                            assert!(actual.unwrap().is_empty(), "{label} field {}", field.name);
                        }
                        _ => assert!(actual.is_err(), "{label} field {}", field.name),
                    }
                }
            }
            let scope = StableRowScope::from_manifest(
                format!("{label}/{}", manifest.version),
                &manifest,
                &objects,
                1_048_576,
                METADATA_BUDGET,
            )
            .await
            .unwrap();
            let expected_rows: HashMap<u64, &Value> = snapshot["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| (number(&row["_rowid"]), row))
                .collect();
            assert_eq!(scope.visible_rows(), expected_rows.len() as u64);
            for (&id, expected) in &expected_rows {
                let lineage = scope.lineage(id).unwrap();
                let address: u64 = lineage.row.address().into();
                assert_eq!(address, number(&expected["_rowaddr"]));
                assert_eq!(
                    lineage.created_at,
                    Some(number(&expected["_row_created_at_version"]))
                );
                assert_eq!(
                    lineage.last_updated_at,
                    Some(number(&expected["_row_last_updated_at_version"]))
                );
            }
            for id in 0..manifest.next_row_id {
                if !expected_rows.contains_key(&id) {
                    assert!(scope.resolve(id).is_err());
                }
            }
            let mut ids = expected_rows.keys().copied().collect::<Vec<_>>();
            ids.sort_unstable();
            ids.reverse();
            ids.rotate_left(2);
            ids.push(ids[0]);
            let selected = ids
                .iter()
                .map(|id| scope.resolve(*id).unwrap())
                .collect::<Vec<_>>();
            let all_names = manifest
                .schema
                .fields
                .iter()
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>();
            let partial = snapshot["partial_nested"].as_bool().unwrap();
            if partial {
                let result = read_visible_projection(
                    &manifest,
                    &objects,
                    &selected,
                    &all_names,
                    METADATA_BUDGET,
                    MAX_DECODED_BUDGET,
                )
                .await;
                assert!(
                    result.is_err(),
                    "split nested {label} must not synthesize a merged struct"
                );
            }
            let columns = snapshot["projection_order"]
                .as_array()
                .unwrap()
                .iter()
                .map(|name| name.as_str().unwrap())
                .filter(|name| !partial || *name != "meta")
                .collect::<Vec<_>>();
            let batch = read_visible_projection(
                &manifest,
                &objects,
                &selected,
                &columns,
                METADATA_BUDGET,
                MAX_DECODED_BUDGET,
            )
            .await
            .unwrap_or_else(|error| panic!("{label} projection failed: {error}"));
            assert_eq!(batch.num_rows(), ids.len());
            assert_eq!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                columns
            );
            for (position, &id) in ids.iter().enumerate() {
                for (column, name) in columns.iter().enumerate() {
                    assert_eq!(
                        value(batch.column(column).as_ref(), position),
                        expected_rows[&id][*name],
                        "{label} stable ID {id} column {name}"
                    );
                }
            }
            // Negative budget and unknown/duplicate names, independent of
            // underlying data existence and historical same-name fields.
            assert!(read_visible_projection(
                &manifest,
                &objects,
                &selected,
                &["key"],
                1,
                MAX_DECODED_BUDGET
            )
            .await
            .is_err());
            assert!(read_visible_projection(
                &manifest,
                &objects,
                &selected,
                &["key"],
                METADATA_BUDGET,
                1
            )
            .await
            .is_err());
            assert!(read_visible_projection(
                &manifest,
                &objects,
                &selected,
                &["key", "key"],
                METADATA_BUDGET,
                MAX_DECODED_BUDGET
            )
            .await
            .is_err());
            assert!(read_visible_projection(
                &manifest,
                &objects,
                &selected,
                &["not_an_accepted_column"],
                METADATA_BUDGET,
                MAX_DECODED_BUDGET
            )
            .await
            .is_err());
            if label == "initial" {
                initial_row = Some(scope.resolve(0).unwrap());
                assert!(read_visible_projection(
                    &manifest,
                    &objects,
                    &selected,
                    &["renamed"],
                    METADATA_BUDGET,
                    MAX_DECODED_BUDGET
                )
                .await
                .is_err());
                let fragment = &manifest.fragments[0];
                let file = fragment
                    .files
                    .iter()
                    .find(|file| file.fields.contains(&0))
                    .unwrap();
                let mut missing = objects.clone();
                missing
                    .receipts
                    .remove(&(file.base_id, objects.file_path(&manifest, file).unwrap()))
                    .unwrap();
                assert!(read_visible_projection(
                    &manifest,
                    &missing,
                    &selected,
                    &["key"],
                    METADATA_BUDGET,
                    MAX_DECODED_BUDGET
                )
                .await
                .is_err());
                let mut forged = manifest.clone();
                let field = forged.schema.field_by_id_mut(1).unwrap();
                let mut widened =
                    Field::try_from(&ArrowField::new("small", DataType::Int64, true)).unwrap();
                widened.id = field.id;
                widened.parent_id = field.parent_id;
                *field = widened;
                // Real old Int32 bytes cannot be decoded as a made-up Int64
                // field with the same durable ID; legitimate cast allocates a new ID.
                assert!(read_visible_projection(
                    &forged,
                    &objects,
                    &selected,
                    &["small"],
                    METADATA_BUDGET,
                    MAX_DECODED_BUDGET
                )
                .await
                .is_err());
                let mut duplicate = manifest.clone();
                Arc::make_mut(&mut duplicate.fragments)[0]
                    .files
                    .push(file.clone());
                assert!(read_visible_projection(
                    &duplicate,
                    &objects,
                    &selected,
                    &["key"],
                    METADATA_BUDGET,
                    MAX_DECODED_BUDGET
                )
                .await
                .is_err());
            } else {
                assert!(read_visible_projection(
                    &manifest,
                    &objects,
                    &[initial_row.clone().unwrap()],
                    &["key"],
                    METADATA_BUDGET,
                    MAX_DECODED_BUDGET
                )
                .await
                .is_err());
            }
            if label == "drop" {
                assert!(read_visible_projection(
                    &manifest,
                    &objects,
                    &selected,
                    &["gone"],
                    METADATA_BUDGET,
                    MAX_DECODED_BUDGET
                )
                .await
                .is_err());
            }
            if label == "add-all-null" {
                let mut required = manifest.clone();
                required
                    .schema
                    .fields
                    .iter_mut()
                    .find(|field| field.name == "optional")
                    .unwrap()
                    .nullable = false;
                assert!(read_visible_projection(
                    &required,
                    &objects,
                    &selected,
                    &["optional"],
                    METADATA_BUDGET,
                    MAX_DECODED_BUDGET
                )
                .await
                .is_err());
            }
            history.insert(
                label.to_owned(),
                expected_rows
                    .into_iter()
                    .map(|(id, row)| (id, row.clone()))
                    .collect(),
            );
        }
        assert!(
            tombstone_seen,
            "actual V2.0 nested field tombstone must be exercised"
        );
        assert_eq!(
            field_history["initial"]["small"],
            field_history["rename"]["renamed"]
        );
        assert_ne!(
            field_history["rename"]["renamed"],
            field_history["widen"]["renamed"]
        );
        assert_ne!(
            field_history["initial"]["gone"],
            field_history["readd-same-name"]["gone"]
        );
        assert_eq!(history["add-all-null"][&0]["optional"], Value::Null);
        assert_eq!(history["widen"][&0]["renamed"], json!(i32::MIN as i64));
        assert_eq!(history["widen"][&2]["renamed"], json!(i32::MAX as i64));
        let updated = &history["stable-partial-update"];
        assert_eq!(updated[&2]["renamed"], json!(i32::MAX as i64 + 100));
        assert_eq!(updated[&2]["optional"], json!(10002));
        assert_ne!(
            updated[&2]["_rowaddr"],
            history["nested-drop"][&2]["_rowaddr"]
        );
        assert!(!history["stable-delete"].contains_key(&7));
        assert_eq!(history["stable-compact"], history["stable-clone"]);
    });
}

#[test]
fn official_table_project_persists_id_preserving_reorder_without_rewriting_real_carriers() {
    runtime().block_on(async {
        use crate::{
            table::accepted_objects::SnapshotAuthority,
            table::control_metadata::observe,
            storage::exact_object::{ExactObject, ExactReadOnlyStore},
        };
        use lance_io::object_store::ObjectStore as LanceStore;
        use lance_table::{
            format::pb,
            io::{commit::write_manifest_file_to_path, manifest::read_manifest},
            transaction::Transaction,
        };
        use object_store::{path::Path, ObjectStoreExt};
        use prost::Message;
        use sha2::{Digest, Sha256};

        let root = root();
        let document: Value = serde_json::from_slice(
            &std::fs::read(root.join("schema-evolution-fixtures.json")).unwrap(),
        )
        .unwrap();
        let snapshot = document["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["label"] == "readd-same-name")
            .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let (original, mut objects, _) = load_fixture_scope(&root, snapshot, &store).await;
        let old_scope = StableRowScope::from_manifest(
            "old".to_owned(),
            &original,
            &objects,
            1_048_576,
            METADATA_BUDGET,
        )
        .await
        .unwrap();
        // The production-shaped adapter takes the exact accepted session and
        // original persistent field IDs, not a caller-supplied Arrow schema.
        let input = crate::qualification::fixture_scope::snapshot_input(&root, snapshot, &store).await;
        let source_hash = input.manifest_sha256;
        let session = crate::table::snapshot::SnapshotReadSession::open(
            input,
            1_048_576,
            METADATA_BUDGET,
            MAX_DECODED_BUDGET,
        )
        .await
        .unwrap();
        let mut schema = original.schema.clone();
        schema.fields.reverse();
        let order = schema.fields.iter().map(|field| field.id).collect::<Vec<_>>();
        let timestamp = original.timestamp_nanos + 1;
        let transaction_id = uuid::Uuid::new_v4();
        let intent_id = "a".repeat(64);
        let candidate = session
            .prepare_schema_reorder(&order, &intent_id, transaction_id, timestamp)
            .await
            .unwrap();
        drop(session);
        assert_eq!(candidate.source_manifest_sha256, source_hash);
        assert_eq!(candidate.transaction.read_version, original.version);
        assert_eq!(candidate.transaction.uuid, transaction_id.hyphenated().to_string());
        assert_eq!(candidate.transaction.tag.as_deref(), Some(intent_id.as_str()));
        let transaction = candidate.transaction;
        let transaction_bytes = candidate.transaction_bytes;
        let mut built = candidate.manifest;
        assert_eq!(built.version, original.version + 1);
        assert_eq!(built.schema.fields, schema.fields);
        assert_eq!(built.fragments, original.fragments);
        assert_eq!(built.next_row_id, original.next_row_id);
        assert!(built.uses_stable_row_ids());
        assert_eq!(built.timestamp_nanos, timestamp);
        assert_eq!(built.data_storage_format, original.data_storage_format);
        // Persist the actual SDK output to an isolated memory object, then
        // freeze and re-open the bytes via the same exact receipt adapter.
        // This does NOT publish a Dataset commit or grant write authority.
        let sdk = LanceStore::memory();
        let sidecar = Path::from(format!(
            "_transactions/{}",
            built.transaction_file.as_deref().unwrap()
        ));
        sdk.inner
            .put(&sidecar, transaction_bytes.clone().into())
            .await
            .unwrap();
        let sidecar_receipt = observe(sdk.inner.as_ref(), &sidecar, None).await.unwrap();
        let exact_sidecar = ExactObject::new(
            sdk.inner.clone(),
            sidecar_receipt,
            METADATA_BUDGET as usize,
        )
        .unwrap();
        let mut chunks = exact_sidecar
            .stream_range(0..exact_sidecar.size(), 65_536)
            .await
            .unwrap();
        let mut persisted = Vec::new();
        while let Some(chunk) = chunks.try_next().await.unwrap() {
            persisted.extend_from_slice(&chunk);
        }
        assert_eq!(persisted, transaction_bytes);
        assert_eq!(
            Transaction::try_from(pb::Transaction::decode(persisted.as_slice()).unwrap())
                .unwrap(),
            transaction
        );
        let path = Path::from(format!(
            "_versions/{:020}.manifest",
            u64::MAX - built.version
        ));
        write_manifest_file_to_path(
            &sdk,
            &mut built,
            None,
            &path,
            Some(lance_table::format::Transaction::try_from(&transaction).unwrap()),
        )
        .await
        .unwrap();
        let receipt = observe(sdk.inner.as_ref(), &path, None).await.unwrap();
        let exact = ExactObject::new(sdk.inner.clone(), receipt, METADATA_BUDGET as usize).unwrap();
        let mut chunks = exact.stream_range(0..exact.size(), 65_536).await.unwrap();
        let mut digest = Sha256::new();
        while let Some(chunk) = chunks.try_next().await.unwrap() {
            digest.update(chunk);
        }
        let size = exact.size();
        let frozen = crate::storage::sdk::scoped_lance_store(Arc::new(ExactReadOnlyStore::new(
            exact,
            METADATA_BUDGET,
        )));
        let accepted = read_manifest(&frozen, &path, Some(size)).await.unwrap();
        assert_eq!(accepted.version, built.version);
        assert_eq!(accepted.transaction_file, built.transaction_file);
        assert_eq!(accepted.tag.as_deref(), Some(intent_id.as_str()));
        assert_eq!(accepted.schema.fields, schema.fields);
        assert_eq!(accepted.fragments, original.fragments);
        assert_eq!(accepted.next_row_id, original.next_row_id);
        assert!(accepted.uses_stable_row_ids());
        assert_eq!(accepted.timestamp_nanos, timestamp);
        assert_eq!(accepted.data_storage_format, original.data_storage_format);
        objects.authority =
            SnapshotAuthority::verified(path, accepted.version, crate::write::write_identity::hex_digest(&digest.finalize()));
        let scope = StableRowScope::from_manifest(
            "reordered-table-project".to_owned(),
            &accepted,
            &objects,
            1_048_576,
            METADATA_BUDGET,
        )
        .await
        .unwrap();
        let ids = [7, 0, 2, 0, 4, 1];
        let selected = ids
            .iter()
            .map(|id| scope.resolve(*id).unwrap())
            .collect::<Vec<_>>();
        let columns = accepted
            .schema
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<Vec<_>>();
        let rows = snapshot["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| (number(&row["_rowid"]), row))
            .collect::<HashMap<_, _>>();
        let batch = read_visible_projection(
            &accepted,
            &objects,
            &selected,
            &columns,
            METADATA_BUDGET,
            MAX_DECODED_BUDGET,
        )
        .await
        .unwrap();
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            columns
        );
        for (position, id) in ids.into_iter().enumerate() {
            let old = old_scope.lineage(id).unwrap();
            let new = scope.lineage(id).unwrap();
            assert_eq!(old.row.address(), new.row.address());
            assert_eq!(
                (old.created_at, old.last_updated_at),
                (new.created_at, new.last_updated_at)
            );
            for (column, name) in columns.iter().enumerate() {
                assert_eq!(
                    value(batch.column(column).as_ref(), position),
                    rows[&id][*name]
                );
            }
        }
        assert!(read_visible_projection(
            &accepted,
            &objects,
            &[old_scope.resolve(0).unwrap()],
            &["key"],
            METADATA_BUDGET,
            MAX_DECODED_BUDGET
        )
        .await
        .is_err());
    });
}
