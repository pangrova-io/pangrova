use super::*;
use arrow_array::Int64Array;
use futures::TryStreamExt;
use object_store::{local::LocalFileSystem, ObjectStore};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, path::PathBuf, sync::Arc};

use crate::{
    qualification::fixture_scope::{base, load_fixture_scope, number},
    read::physical_file::{open_exact_blob_file, read_accepted_projection, METADATA_BUDGET},
    read::row_lineage::StableRowScope,
};

fn root() -> PathBuf {
    PathBuf::from(
        std::env::var("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT")
            .expect("Generate both pinned SDK physical fixtures first"),
    )
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn compare_descriptor(actual: &Descriptor, expected: &Value) {
    let kind = number(&expected["kind"]);
    let position = number(&expected["position"]);
    let size = number(&expected["size"]);
    let id = u32::try_from(number(&expected["blob_id"])).unwrap();
    let uri = expected["blob_uri"].as_str().unwrap();
    match actual {
        Descriptor::Inline(range) => {
            assert_eq!(kind, 0);
            assert_eq!(range, &(position..position + size));
        }
        Descriptor::Packed { blob_id, range } => {
            assert_eq!(kind, 1);
            assert_eq!(*blob_id, id);
            assert_eq!(range, &(position..position + size));
        }
        Descriptor::Dedicated {
            blob_id,
            size: actual_size,
        } => {
            assert_eq!(kind, 2);
            assert_eq!(*blob_id, id);
            assert_eq!(*actual_size, size);
        }
        Descriptor::External {
            base_id,
            uri: actual_uri,
            position: actual_position,
            size: actual_size,
        } => {
            assert_eq!(kind, 3);
            assert_eq!(*base_id, id);
            assert_eq!(actual_uri, uri);
            assert_eq!(*actual_position, position);
            assert_eq!(*actual_size, size);
        }
        Descriptor::Managed {
            explicit_base,
            relative,
            range,
        } => {
            assert_eq!(kind, if explicit_base.is_some() { 5 } else { 4 });
            assert_eq!(*explicit_base, (kind == 5).then_some(id));
            assert_eq!(relative.as_ref(), uri);
            assert_eq!(range, &(position..position + size));
        }
    }
}

#[test]
fn actual_sdk_blob_descriptors_resolve_exact_owned_payloads_and_stable_rows_use_snapshot_addresses()
{
    runtime().block_on(async {
        let root = root();
        let snapshots: Value =
            serde_json::from_slice(&std::fs::read(root.join("blob-fixtures.json")).unwrap())
                .unwrap();
        let snapshots = snapshots.as_array().unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut history: HashMap<String, HashMap<u64, (u64, Value, Option<String>)>> =
            HashMap::new();
        let mut prior_managed = None;
        let mut observed_kinds = std::collections::HashSet::new();
        for snapshot in snapshots {
            let label = snapshot["label"].as_str().unwrap();
            let (manifest, objects, base_dirs) = load_fixture_scope(&root, snapshot, &store).await;
            assert_eq!(
                manifest.fragments.len(),
                snapshot["files"].as_array().unwrap().len()
            );
            if label == "managed-after" {
                // The real compaction fixture places all three hidden lineage
                // columns in the same physical file as the semantic Blob.
                assert!(manifest
                    .fragments
                    .iter()
                    .all(|fragment| fragment.spilled_row_lineage_field_ids().len() == 3));
            }
            if label == "managed-before" {
                prior_managed = Some((manifest.clone(), objects.clone()));
            }
            let identifier = format!("{label}/{}", number(&snapshot["version"]));
            let stable = StableRowScope::from_manifest(
                identifier.clone(),
                &manifest,
                &objects,
                1_048_576,
                METADATA_BUDGET,
            )
            .await
            .unwrap();
            let stale_same_label = if label == "managed-after" {
                let (prior_manifest, prior_objects) = prior_managed.as_ref().unwrap();
                Some(
                    StableRowScope::from_manifest(
                        identifier.clone(),
                        prior_manifest,
                        prior_objects,
                        1_048_576,
                        METADATA_BUDGET,
                    )
                    .await
                    .unwrap(),
                )
            } else {
                None
            };
            let wrong_scope = StableRowScope::from_manifest(
                "different".into(),
                &manifest,
                &objects,
                1_048_576,
                METADATA_BUDGET,
            )
            .await
            .unwrap();
            assert_eq!(
                stable.visible_rows(),
                snapshot["rows"].as_array().unwrap().len() as u64
            );
            assert!(stable.resolve(u64::MAX).is_err());
            assert!(StableRowScope::from_manifest(
                identifier.clone(),
                &manifest,
                &objects,
                1,
                METADATA_BUDGET
            )
            .await
            .is_err());
            let mut duplicate = manifest.clone();
            Arc::make_mut(&mut duplicate.fragments).push(manifest.fragments[0].clone());
            assert!(StableRowScope::from_manifest(
                identifier.clone(),
                &duplicate,
                &objects,
                1_048_576,
                METADATA_BUDGET
            )
            .await
            .is_err());
            let mut inventory = SnapshotInventory {
                snapshot: identifier.clone(),
                files: HashMap::new(),
                objects,
            };
            let expected_rows: HashMap<u64, &Value> = snapshot["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| (number(&row["address"]), row))
                .collect();
            let mut resolved_history = HashMap::new();
            for entry in snapshot["files"].as_array().unwrap() {
                let fragment = u32::try_from(number(&entry["fragment"])).unwrap();
                let rows = number(&entry["rows"]);
                let file = &entry["files"].as_array().unwrap()[0];
                let base = base(&file["base"]);
                let path = Path::from_absolute_path(
                    base_dirs[&base]
                        .join("data")
                        .join(file["path"].as_str().unwrap()),
                )
                .unwrap();
                let accepted_fragment = manifest
                    .fragments
                    .iter()
                    .find(|f| f.id == u64::from(fragment))
                    .unwrap();
                assert_eq!(accepted_fragment.physical_rows, Some(rows as usize));
                assert_eq!(accepted_fragment.files.len(), 1);
                let accepted_file = &accepted_fragment.files[0];
                assert_eq!(accepted_file.path, file["path"].as_str().unwrap());
                assert_eq!(accepted_file.base_id, base);
                assert_eq!(
                    accepted_file.fields.as_ref(),
                    file["fields"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_i64().unwrap() as i32)
                        .collect::<Vec<_>>()
                );
                let (reader, field_id, carrier) = open_exact_blob_file(
                    &inventory.objects,
                    &manifest,
                    u64::from(fragment),
                    &["key", "payload"],
                    "payload",
                    64 * 1024 * 1024,
                )
                .await
                .unwrap();
                // Resolve from the actual carrier opened by the official file reader,
                // and independently compare it with the SDK manifest fixture.
                assert_eq!(carrier.base, base);
                assert_eq!(carrier.path, path);
                assert_eq!(carrier.physical_rows, rows);
                assert!(inventory
                    .files
                    .insert((fragment, field_id), carrier)
                    .is_none());
                let mut batches = read_accepted_projection(&reader, 0..rows, 2).await.unwrap();
                let mut offset = 0_u32;
                while let Some(batch) = batches.try_next().await.unwrap() {
                    let schema = batch.schema();
                    let field = schema.field(1);
                    let arrays = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .unwrap();
                    let keys = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    for row in 0..batch.num_rows() {
                        let address = RowAddress::new_from_parts(fragment, offset);
                        offset += 1;
                        let raw: u64 = address.into();
                        let expected = expected_rows[&raw];
                        assert_eq!(keys.value(row) as u64, number(&expected["key"]));
                        let selected_lineage = stable.lineage(number(&expected["row_id"])).unwrap();
                        assert!(selected_lineage
                            .created_at
                            .is_none_or(|version| version <= manifest.version));
                        assert!(selected_lineage
                            .last_updated_at
                            .is_none_or(|version| version <= manifest.version));
                        let selection = selected_lineage.row;
                        assert_eq!(selection.address(), address);
                        let descriptor = decode(field, arrays, row).unwrap();
                        let actual_path = match descriptor {
                            None => {
                                assert!(expected["descriptor"].is_null());
                                None
                            }
                            Some(descriptor) => {
                                compare_descriptor(&descriptor, &expected["descriptor"]);
                                observed_kinds.insert(number(&expected["descriptor"]["kind"]));
                                // An ordinary SQL struct of precisely this shape is not a Blob.
                                let ordinary = field.clone().with_metadata(HashMap::new());
                                assert!(decode(&ordinary, arrays, row).is_err());
                                if matches!(descriptor, Descriptor::External { .. }) {
                                    assert!(inventory
                                        .resolve(&selection, field_id, &descriptor)
                                        .is_err());
                                    None
                                } else {
                                    let resolved = inventory
                                        .resolve(&selection, field_id, &descriptor)
                                        .unwrap();
                                    let mut digest = Sha256::new();
                                    let mut bytes = 0_u64;
                                    let mut chunks = resolved.stream_range(0..resolved.size(), 32).await.unwrap();
                                    while let Some(chunk) = chunks.try_next().await.unwrap() {
                                        assert!(chunk.len() <= 32);
                                        bytes += chunk.len() as u64;
                                        digest.update(chunk);
                                    }
                                    assert_eq!(bytes, number(&expected["size"]));
                                    assert_eq!(
                                        crate::write::write_identity::hex_digest(&digest.finalize()),
                                        expected["sha256"].as_str().unwrap()
                                    );
                                    // A row capability can only come from its
                                    // stable-ID scope, never a fabricated address.
                                    let wrong_snapshot =
                                        wrong_scope.resolve(number(&expected["row_id"])).unwrap();
                                    assert!(inventory
                                        .resolve(&wrong_snapshot, field_id, &descriptor)
                                        .is_err());
                                    if let Some(stale) = &stale_same_label {
                                        let stale_row =
                                            stale.resolve(number(&expected["row_id"])).unwrap();
                                        assert_eq!(stale_row.snapshot(), identifier);
                                        assert!(inventory
                                            .resolve(&stale_row, field_id, &descriptor)
                                            .is_err());
                                    }
                                    assert!(stable.resolve(u64::MAX).is_err());
                                    let key = resolved.object.location().clone();
                                    // An exact receipt is mandatory even though the physical backing object still exists.
                                    let object_key = inventory
                                        .objects
                                        .receipts
                                        .iter()
                                        .find(|(_, obj)| obj.location() == &key)
                                        .map(|(key, _)| key.clone())
                                        .unwrap();
                                    let receipt =
                                        inventory.objects.receipts.remove(&object_key).unwrap();
                                    assert!(inventory
                                        .resolve(&selection, field_id, &descriptor)
                                        .is_err());
                                    inventory.objects.receipts.insert(object_key, receipt);
                                    Some(resolved.object.location().to_string())
                                }
                            }
                        };
                        resolved_history.insert(
                            number(&expected["row_id"]),
                            (raw, expected["descriptor"].clone(), actual_path),
                        );
                    }
                }
                assert_eq!(u64::from(offset), rows);
            }
            assert_eq!(resolved_history.len(), expected_rows.len());
            history.insert(label.to_owned(), resolved_history);
        }
        assert_eq!(
            observed_kinds,
            std::collections::HashSet::from([0, 1, 2, 3, 4, 5])
        );
        let before = &history["managed-before"];
        let after = &history["managed-after"];
        assert_eq!(
            before.keys().collect::<std::collections::HashSet<_>>(),
            after.keys().collect()
        );
        assert!(before
            .iter()
            .any(|(stable_id, prior)| prior.0 != after[stable_id].0));
        for (stable_id, prior) in before {
            let current = &after[stable_id];
            if prior.1["kind"].as_u64() == Some(4) {
                assert_eq!(prior.1, current.1);
                assert_eq!(prior.2, current.2);
            }
        }
    });
}
