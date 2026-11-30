use super::*;
use crate::fixture_scope::{base, load_fixture_scope, number};
use object_store::{local::LocalFileSystem, ObjectStore};
use serde_json::Value;
use std::path::PathBuf;

fn root() -> PathBuf {
    PathBuf::from(
        std::env::var("PANGROVA_LANCE_LINEAGE_FIXTURE_ROOT")
            .expect("Generate real official SDK lineage fixtures first"),
    )
}
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}
fn values(value: &Value) -> Vec<i32> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|item| i32::try_from(item.as_i64().unwrap()).unwrap())
        .collect()
}

#[test]
fn real_sdk_spilled_lineage_matches_historical_rows_across_layouts_updates_and_clone() {
    runtime().block_on(async {
        let root = root();
        let snapshots: Value =
            serde_json::from_slice(&std::fs::read(root.join("lineage-fixtures.json")).unwrap())
                .unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let mut history = HashMap::<String, HashMap<u64, (u64, u64, u64)>>::new();
        let mut actual_carriers = Vec::new();
        for snapshot in snapshots.as_array().unwrap() {
            let label = snapshot["label"].as_str().unwrap();
            let (manifest, objects, _) = load_fixture_scope(&root, snapshot, &store).await;
            let identifier = format!("{label}/{}", manifest.version);
            assert_eq!(
                manifest.fragments.len(),
                snapshot["fragments"].as_array().unwrap().len()
            );
            for expected in snapshot["fragments"].as_array().unwrap() {
                let fragment = manifest
                    .fragments
                    .iter()
                    .find(|fragment| fragment.id == number(&expected["id"]))
                    .unwrap();
                assert_eq!(
                    fragment.physical_rows,
                    Some(number(&expected["rows"]) as usize)
                );
                assert_eq!(
                    fragment.deletion_file.is_some(),
                    expected["deleted"].as_bool().unwrap()
                );
                assert_eq!(
                    !fragment.overlays.is_empty(),
                    expected["overlays"].as_bool().unwrap()
                );
                if let Some(deletion) = &fragment.deletion_file {
                    use crate::exact_object::ExactReadOnlyStore;
                    use lance_io::object_store::ObjectStore as LanceStore;
                    use lance_table::io::deletion::read_deletion_file;
                    let expected_meta = &expected["deletion"];
                    assert_eq!(
                        deletion.read_version,
                        number(&expected_meta["read_version"])
                    );
                    assert_eq!(deletion.id, number(&expected_meta["id"]));
                    assert_eq!(deletion.base_id, base(&expected_meta["base"]));
                    assert_eq!(
                        deletion.num_deleted_rows,
                        Some(number(&expected_meta["num_deleted_rows"]) as usize)
                    );
                    assert_eq!(
                        deletion.file_type.suffix(),
                        if expected_meta["file_type"] == "array" {
                            "arrow"
                        } else {
                            "bin"
                        }
                    );
                    let path = objects
                        .deletion_path(&manifest, fragment.id, deletion)
                        .unwrap();
                    let exact = objects.require(deletion.base_id, &path).unwrap();
                    assert_eq!(exact.size(), number(&expected_meta["size"]));
                    let count = fragment.physical_rows.unwrap() as u64;
                    let vector = read_exact_deletion(
                        &manifest,
                        fragment,
                        &objects,
                        count,
                        &MetadataReadBudget::new(METADATA_BUDGET),
                    )
                    .await
                    .unwrap();
                    // Compare to the actual official deletion reader, using
                    // the identical exact receipt and accepted base. The
                    // production-independent bounded guard uses the same codecs.
                    let mut sdk = LanceStore::memory();
                    sdk.inner = Arc::new(ExactReadOnlyStore::new(exact.clone(), METADATA_BUDGET));
                    let official = read_deletion_file(
                        fragment.id,
                        deletion,
                        objects.root(deletion.base_id).unwrap(),
                        &sdk,
                    )
                    .await
                    .unwrap();
                    assert_eq!(
                        vector.to_sorted_iter().collect::<Vec<_>>(),
                        official.to_sorted_iter().collect::<Vec<_>>()
                    );
                    let mut missing = objects.clone();
                    assert!(missing.receipts.remove(&(deletion.base_id, path)).is_some());
                    assert!(read_exact_deletion(
                        &manifest,
                        fragment,
                        &missing,
                        count,
                        &MetadataReadBudget::new(METADATA_BUDGET)
                    )
                    .await
                    .is_err());
                    assert!(read_exact_deletion(
                        &manifest,
                        fragment,
                        &objects,
                        count,
                        &MetadataReadBudget::new(exact.size() - 1)
                    )
                    .await
                    .is_err());
                    let mut wrong = fragment.clone();
                    wrong.deletion_file.as_mut().unwrap().num_deleted_rows =
                        Some(deletion.num_deleted_rows.unwrap() + 1);
                    assert!(read_exact_deletion(
                        &manifest,
                        &wrong,
                        &objects,
                        count,
                        &MetadataReadBudget::new(METADATA_BUDGET)
                    )
                    .await
                    .is_err());
                    let mut unknown_count = fragment.clone();
                    unknown_count
                        .deletion_file
                        .as_mut()
                        .unwrap()
                        .num_deleted_rows = None;
                    assert!(read_exact_deletion(
                        &manifest,
                        &unknown_count,
                        &objects,
                        count,
                        &MetadataReadBudget::new(METADATA_BUDGET)
                    )
                    .await
                    .is_err());
                    let mut future = fragment.clone();
                    future.deletion_file.as_mut().unwrap().read_version = manifest.version + 1;
                    assert!(read_exact_deletion(
                        &manifest,
                        &future,
                        &objects,
                        count,
                        &MetadataReadBudget::new(METADATA_BUDGET)
                    )
                    .await
                    .is_err());
                    if let Some(base) = deletion.base_id {
                        let mut invalid_base = manifest.clone();
                        invalid_base
                            .base_paths
                            .get_mut(&base)
                            .unwrap()
                            .is_dataset_root = false;
                        assert!(read_exact_deletion(
                            &invalid_base,
                            fragment,
                            &objects,
                            count,
                            &MetadataReadBudget::new(METADATA_BUDGET)
                        )
                        .await
                        .is_err());
                    }
                }
                let kinds = [LineageKind::Id, LineageKind::Created, LineageKind::Updated];
                let spilled = fragment.spilled_row_lineage_field_ids();
                assert_eq!(
                    kinds.map(|kind| spilled.contains(&kind.id())).as_slice(),
                    expected["spilled"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|x| x.as_bool().unwrap())
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    fragment.files.len(),
                    expected["files"].as_array().unwrap().len()
                );
                for (file, wanted) in fragment
                    .files
                    .iter()
                    .zip(expected["files"].as_array().unwrap())
                {
                    assert_eq!(file.path, wanted["path"].as_str().unwrap());
                    assert_eq!(file.base_id, base(&wanted["base"]));
                    assert_eq!(file.fields.as_ref(), values(&wanted["fields"]));
                    assert_eq!(
                        file.column_indices.as_ref(),
                        values(&wanted["column_indices"])
                    );
                    assert_eq!(file.file_major_version as u64, number(&wanted["major"]));
                    assert_eq!(file.file_minor_version as u64, number(&wanted["minor"]));
                    assert_eq!(
                        file.file_size_bytes.get().unwrap().get(),
                        number(&wanted["size"])
                    );
                }
            }
            let physical_rows: u64 = manifest
                .fragments
                .iter()
                .map(|f| f.physical_rows.unwrap() as u64)
                .sum();
            let scope = StableRowScope::from_manifest(
                identifier.clone(),
                &manifest,
                &objects,
                MAX_STABLE_SCOPE_ROWS,
                METADATA_BUDGET,
            )
            .await
            .unwrap();
            assert!(scope.resolve(u64::MAX).is_err());
            assert!(StableRowScope::from_manifest(
                identifier.clone(),
                &manifest,
                &objects,
                physical_rows - 1,
                METADATA_BUDGET
            )
            .await
            .is_err());
            let mut rows = HashMap::new();
            for row in snapshot["rows"].as_array().unwrap() {
                let id = number(&row["_rowid"]);
                let resolved = scope.lineage(id).unwrap();
                let address: u64 = resolved.row.address().into();
                assert_eq!(resolved.row.snapshot(), identifier);
                assert_eq!(address, number(&row["_rowaddr"]));
                assert_eq!(
                    resolved.created_at,
                    Some(number(&row["_row_created_at_version"]))
                );
                assert_eq!(
                    resolved.last_updated_at,
                    Some(number(&row["_row_last_updated_at_version"]))
                );
                assert!(rows
                    .insert(
                        id,
                        (
                            address,
                            resolved.created_at.unwrap(),
                            resolved.last_updated_at.unwrap()
                        )
                    )
                    .is_none());
            }
            assert_eq!(rows.len(), snapshot["rows"].as_array().unwrap().len());
            assert_eq!(scope.visible_rows(), rows.len() as u64);
            for id in 0..manifest.next_row_id {
                if !rows.contains_key(&id) {
                    assert!(scope.resolve(id).is_err(), "deleted ID {id} in {label}");
                }
            }
            // Wrong high-water mark is not a permitted stable-ID interpretation.
            let mut stale = manifest.clone();
            stale.next_row_id = 1;
            assert!(StableRowScope::from_manifest(
                identifier.clone(),
                &stale,
                &objects,
                MAX_STABLE_SCOPE_ROWS,
                METADATA_BUDGET
            )
            .await
            .is_err());
            if label == "2.0-inline" {
                // Negative mutation of actual accepted manifest metadata,
                // never a claimed valid producer: overlay presence alone is
                // outside this scope, even without any advertised flag.
                use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};
                let mut overlay = manifest.clone();
                let fragment = &mut Arc::make_mut(&mut overlay.fragments)[0];
                fragment.overlays.push(DataOverlayFile {
                    data_file: fragment.files[0].clone(),
                    coverage: OverlayCoverage::dense([0_u32].into_iter().collect()),
                    committed_version: manifest.version,
                });
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &overlay,
                    &objects,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET
                )
                .await
                .is_err());
                let mut duplicate = manifest.clone();
                let mut fragment = manifest.fragments[0].clone();
                fragment.id = 12345;
                Arc::make_mut(&mut duplicate.fragments).push(fragment);
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &duplicate,
                    &objects,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET
                )
                .await
                .is_err());
                let mut absent = manifest.clone();
                Arc::make_mut(&mut absent.fragments)[0].created_at_version_meta = None;
                let scope = StableRowScope::from_manifest(
                    identifier.clone(),
                    &absent,
                    &objects,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET,
                )
                .await
                .unwrap();
                assert_eq!(scope.lineage(0).unwrap().created_at, None);
                assert_eq!(scope.lineage(0).unwrap().last_updated_at, Some(1));
            }
            history.insert(label.to_owned(), rows);
            if let Some(fragment) = manifest
                .fragments
                .iter()
                .find(|f| f.has_spilled_row_lineage())
            {
                let field = fragment.spilled_row_lineage_field_ids()[0];
                let carrier = fragment.row_lineage_file(field).unwrap().unwrap();
                let path = objects.file_path(&manifest, carrier).unwrap();
                let key = (carrier.base_id, path.clone());
                let mut missing = objects.clone();
                assert!(missing.receipts.remove(&key).is_some());
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &manifest,
                    &missing,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET
                )
                .await
                .is_err());
                let mut wrong_root = objects.clone();
                wrong_root.base_roots.insert(
                    carrier.base_id,
                    object_store::path::Path::from("unrelated-authority-root"),
                );
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &manifest,
                    &wrong_root,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET
                )
                .await
                .is_err());
                // A duplicate carrier, missing carrier, wrong physical index,
                // missing capability flag, or exhausted metadata budget must
                // not downgrade to a naked physical offset.
                let mut duplicate = manifest.clone();
                let f = Arc::make_mut(&mut duplicate.fragments)
                    .iter_mut()
                    .find(|f| f.id == fragment.id)
                    .unwrap();
                f.files.push(carrier.clone());
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &duplicate,
                    &objects,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET
                )
                .await
                .is_err());
                let mut absent = manifest.clone();
                let f = Arc::make_mut(&mut absent.fragments)
                    .iter_mut()
                    .find(|f| f.id == fragment.id)
                    .unwrap();
                f.files.retain(|file| !file.fields.contains(&field));
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &absent,
                    &objects,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET
                )
                .await
                .is_err());
                let mut bad_column = manifest.clone();
                let f = Arc::make_mut(&mut bad_column.fragments)
                    .iter_mut()
                    .find(|f| f.id == fragment.id)
                    .unwrap();
                let file = f
                    .files
                    .iter_mut()
                    .find(|file| file.fields.contains(&field))
                    .unwrap();
                let pos = file.fields.iter().position(|id| *id == field).unwrap();
                Arc::make_mut(&mut file.column_indices)[pos] = i32::MAX;
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &bad_column,
                    &objects,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET
                )
                .await
                .is_err());
                let mut no_flag = manifest.clone();
                no_flag.reader_feature_flags &= !FLAG_SPILLED_ROW_LINEAGE;
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &no_flag,
                    &objects,
                    MAX_STABLE_SCOPE_ROWS,
                    METADATA_BUDGET
                )
                .await
                .is_err());
                assert!(StableRowScope::from_manifest(
                    identifier.clone(),
                    &manifest,
                    &objects,
                    MAX_STABLE_SCOPE_ROWS,
                    1
                )
                .await
                .is_err());
                if label == "2.0-spilled" || label == "2.1-spilled" {
                    // Two actual unrelated carrier files for aggregate metadata
                    // consumption; not a synthetic carrier or a directory scan.
                    actual_carriers.push((
                        objects.file(&manifest, carrier).unwrap(),
                        carrier.file_version().unwrap(),
                        fragment.physical_rows.unwrap() as u64,
                        lineage_projection(carrier, &[LineageKind::from_id(field).unwrap()])
                            .unwrap(),
                    ));
                }
            }
        }
        // Stable logical IDs survive compaction; creation/update stamps are
        // independent of physical address and of placement.
        for prefix in ["2.0", "2.1"] {
            let before = &history[&format!("{prefix}-inline")];
            let after = &history[&format!("{prefix}-spilled")];
            assert!(before.iter().any(|(id, row)| row.0 != after[id].0));
            for (id, row) in before {
                assert_eq!((row.1, row.2), (after[id].1, after[id].2));
            }
        }
        let before = &history["2.2-inline"];
        let mixed = &history["2.2-mixed-update"];
        let compacted = &history["2.2-spilled"];
        let clone = &history["2.2-clone"];
        assert_eq!(clone, compacted);
        for (id, row) in before {
            assert_eq!(row.1, mixed[id].1);
            assert_eq!(mixed[id].2, if *id < 4 { 5 } else { row.2 });
            assert_eq!(
                (mixed[id].1, mixed[id].2),
                (compacted[id].1, compacted[id].2)
            );
            assert_ne!(mixed[id].0, compacted[id].0);
        }
        let deleted = &history["2.2-deleted"];
        assert_eq!(deleted.len(), 11);
        assert!(!deleted.contains_key(&11));
        for (id, row) in deleted {
            assert_eq!(*row, compacted[id]);
        }
        let before = &history["visibility-array-before"];
        let updated = &history["visibility-array-updated"];
        let deleted = &history["visibility-array-deleted"];
        let clone = &history["visibility-array-clone"];
        let after = &history["visibility-array-compacted"];
        assert_eq!(before.len(), 12);
        assert_eq!(updated.len(), 12);
        assert_eq!(deleted.len(), 11);
        assert_eq!(deleted, clone);
        assert!(!deleted.contains_key(&7));
        for (id, row) in before {
            let current = updated[id];
            if [2, 5].contains(id) {
                assert_ne!(current.0, row.0);
                assert_eq!((current.1, current.2), (1, 3));
            } else {
                assert_eq!(current, *row);
            }
            if *id != 7 {
                assert_eq!(deleted[id], current);
                assert_eq!((after[id].1, after[id].2), (current.1, current.2));
            }
        }
        let bitmap_before = &history["visibility-bitmap-before"];
        let bitmap_deleted = &history["visibility-bitmap-deleted"];
        assert_eq!(bitmap_before.len(), 12_000);
        assert_eq!(bitmap_deleted.len(), 6_000);
        assert_eq!(bitmap_deleted, &history["visibility-bitmap-clone"]);
        for (id, row) in bitmap_before {
            if id % 2 == 0 {
                assert!(!bitmap_deleted.contains_key(id));
            } else {
                assert_eq!(bitmap_deleted[id], *row);
            }
        }
        assert_eq!(actual_carriers.len(), 2);
        let mut costs = Vec::new();
        for (object, version, rows, projection) in &actual_carriers {
            let budget = MetadataReadBudget::new(METADATA_BUDGET);
            open_scoped_file_with_budget(
                object.clone(),
                *version,
                *rows,
                Some(projection.clone()),
                budget.clone(),
            )
            .await
            .unwrap();
            costs.push(METADATA_BUDGET - budget.remaining());
        }
        assert!(costs.iter().all(|cost| *cost > 0));
        let budget = MetadataReadBudget::new(costs.iter().sum::<u64>() - 1);
        let (first, first_version, first_rows, first_projection) = &actual_carriers[0];
        open_scoped_file_with_budget(
            first.clone(),
            *first_version,
            *first_rows,
            Some(first_projection.clone()),
            budget.clone(),
        )
        .await
        .unwrap();
        let (second, second_version, second_rows, second_projection) = &actual_carriers[1];
        assert!(open_scoped_file_with_budget(
            second.clone(),
            *second_version,
            *second_rows,
            Some(second_projection.clone()),
            budget
        )
        .await
        .is_err());
    });
}
