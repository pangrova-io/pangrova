use super::*;
use crate::{
    control_metadata::observe,
    fixture_scope::{load_fixture_scope, number},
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
async fn input(root: &FsPath, fixture: &Value, store: &Arc<dyn ObjectStore>) -> SnapshotReadInput {
    let (manifest, objects, directories) = load_fixture_scope(root, fixture, store).await;
    let entry = &fixture["manifest"];
    let location =
        Path::from_absolute_path(directories[&None].join(entry["path"].as_str().unwrap())).unwrap();
    let receipt = observe(store.as_ref(), &location, None).await.unwrap();
    assert_eq!(receipt.size, number(&entry["size"]));
    SnapshotReadInput {
        membership: ReadMembership::SdkFixture(fixture["label"].as_str().unwrap().to_owned()),
        version: number(&fixture["version"]),
        manifest_sha256: hash(&entry["sha256"]),
        manifest: ExactObject::new(store.clone(), receipt, METADATA_BUDGET as usize).unwrap(),
        dataset_root: objects.base_roots[&None].clone(),
        bases: manifest
            .base_paths
            .iter()
            .map(|(&id, base)| {
                (
                    id,
                    AuthorizedBase {
                        recorded_uri: base.path.clone(),
                        path: objects.base_roots[&Some(id)].clone(),
                        is_dataset_root: base.is_dataset_root,
                    },
                )
            })
            .collect(),
        objects: objects.receipts,
    }
}
async fn open(input: SnapshotReadInput) -> Result<SnapshotReadSession> {
    SnapshotReadSession::open(input, 1_048_576, METADATA_BUDGET, METADATA_BUDGET as usize).await
}
fn import(pair: ExportedBatch) -> RecordBatch {
    let (array, schema) = pair;
    let data = unsafe { ffi::from_ffi(array, &schema) }.unwrap();
    RecordBatch::from(StructArray::from(data))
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
                    .next(crate::reader_output::MAX_BATCH_ROWS + 1)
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
                    let mut stream = blob.stream(17).await.unwrap();
                    let mut bytes = 0;
                    let mut digest = Sha256::new();
                    while let Some(chunk) = stream.try_next().await.unwrap() {
                        assert!(chunk.len() <= 17);
                        bytes += chunk.len() as u64;
                        digest.update(chunk);
                    }
                    assert_eq!(bytes, number(&row["size"]));
                    assert_eq!(<[u8; 32]>::from(digest.finalize()), hash(&row["sha256"]));
                    owned += 1;
                }
            }
        }
        assert_eq!(owned, 16);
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
