use super::*;
use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, file_split_detail::ReadUnit, CatalogExecutionBinding, Checksum,
        DatasetScanPartitionsRequest, DatasetScanPartitionsResult, FileFormat, FileSplitDetail,
        ObjectStoreExecutionBinding, SecurityContext,
    },
    modern_ordinary_read_ffi::*,
    modern_storage_ffi::{lance_ffi_buffer_free, lance_ffi_storage_close, lance_ffi_storage_open, LanceCBuffer},
};
use arrow_array::{ffi, Int64Array, StructArray};
use arrow_schema::ffi::FFI_ArrowSchema;
use prost::Message;
use std::{ffi::CString, fs, path::PathBuf};

struct Isolated(PathBuf);
impl Drop for Isolated {
    fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); }
}

#[test]
fn ordinary_catalog_dataset_reads_original_sdk_partition_and_row_addresses() {
    verify_original_dataset("legacy-dataset", 1, false);
    verify_original_dataset("legacy-deleted-dataset", 2, true);
    #[cfg(all(feature = "official-candidate", feature = "qualification"))]
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap()
        .block_on(crate::modern_snapshot_change::initial_ordinary_tests::require_official_stage_candidate_file_projection());
    #[cfg(all(feature = "official-candidate", feature = "qualification"))]
    crate::modern_selected_read_ffi::tests::actual_host_selected_partition_reads_original_values_and_retains_arrow_after_close();
    #[cfg(all(feature = "official-candidate", feature = "qualification", not(feature = "native-owner-fixtures")))]
    crate::modern_selected_read_ffi::tests::actual_host_oss_selected_partition_reads_original_sdk_values();
}

fn verify_original_dataset(name: &str, expected_version: u64, positions_only: bool) {
    let fixture = PathBuf::from(std::env::var("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT").unwrap())
        .join(name);
    // The linked consumer uses the exact same genuine generated source and
    // canonical page, not a second hand-built membership. Normal unit tests
    // retain their original automatically scoped temporary owner.
    let export = std::env::var_os("PANGROVA_LANCE_MANAGED_ABI_FIXTURE_ROOT").map(PathBuf::from);
    let temporary = export.is_none().then(|| {
        Isolated(std::env::temp_dir().join(format!(
            "pangrova-ordinary-dataset-{}", uuid::Uuid::new_v4()
        )))
    });
    let scope = if let Some(root) = &export {
        let scope = root.join(name);
        fs::create_dir(&scope).unwrap();
        scope
    } else {
        temporary.as_ref().unwrap().0.clone()
    };
    let dataset = scope.join("dataset");
    fs::create_dir_all(dataset.join("data")).unwrap();
    fs::create_dir_all(dataset.join("_pangrova/prepared")).unwrap();
    let member = "a".repeat(64);
    let relative = format!("_pangrova/prepared/{member}.manifest");
    let catalog = CatalogExecutionBinding {
        catalog_name: "lake".into(), connector_provider: "lance".into(),
        catalog_incarnation_id: "fixture".into(), catalog_revision: 1, ..Default::default()
    };
    let (version, manifest_hash, schema_hash, physical_rows, fragment_id, size) = {
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        runtime.block_on(async {
            let store = LanceStore::local();
            let path = fs::read_dir(fixture.join("_versions")).unwrap().filter_map(|entry| {
                let path = entry.unwrap().path();
                let filename = path.file_name()?.to_str()?;
                (ManifestNamingScheme::V1.parse_version(filename) == Some(expected_version))
                    .then_some(path)
            }).next().unwrap();
            let mut manifest = read_manifest(&store, &Path::from_absolute_path(&path).unwrap(), None).await.unwrap();
            assert_eq!(manifest.version, expected_version);
            assert_eq!(manifest.fragments.len(), 1);
            assert!(manifest.base_paths.is_empty());
            let fragment = &manifest.fragments[0];
            let fragment_id = fragment.id;
            let physical_rows = fragment.physical_rows.unwrap() as u64;
            assert_eq!(physical_rows, 3);
            assert_eq!(fragment.deletion_file.is_some(), positions_only);
            if let Some(deletion) = &fragment.deletion_file {
                let relative = lance_table::io::deletion::deletion_file_path(&Path::default(), fragment.id, deletion);
                let target = dataset.join(relative.as_ref());
                fs::create_dir_all(target.parent().unwrap()).unwrap();
                fs::copy(fixture.join(relative.as_ref()), target).unwrap();
            }
            for file in &fragment.files {
                let target = dataset.join("data").join(&file.path);
                fs::create_dir_all(target.parent().unwrap()).unwrap();
                fs::copy(fixture.join("data").join(&file.path), target).unwrap();
            }
            manifest.tag = Some(member.clone());
            let schema_hash = legacy_digest(&Schema::from(&manifest.schema)).unwrap();
            let original = dataset.join(&relative);
            lance_table::io::commit::write_manifest_file_to_path(&store, &mut manifest, None,
                &Path::from_absolute_path(&original).unwrap(), None).await.unwrap();
            let bytes = fs::read(&original).unwrap();
            let manifest_hash: [u8;32] = Sha256::digest(&bytes).into();
            (manifest.version, manifest_hash, schema_hash, physical_rows, fragment_id, bytes.len() as u64)
        })
    };
    let checksum = |digest: [u8;32]| Checksum { algorithm: Algorithm::Sha256 as i32, digest: digest.to_vec() };
    let source = AcceptedSourceSnapshotRef {
        dataset_uri: dataset.to_str().unwrap().into(), version,
        table_id: "ordinary-test-table".into(), table_generation: 1, tenant_id: "fixture".into(),
        catalog: Some(catalog.clone()), accepted_origin_catalog_revision: 1,
        size_bytes: size, naming_scheme: "V1".into(), membership_id: member,
        manifest_relative_path: relative, manifest_sha256: Some(checksum(manifest_hash)),
        physical_schema_sha256: Some(checksum(schema_hash)), ..Default::default()
    };
    let binding = ObjectStoreExecutionBinding {
        catalog: Some(catalog.clone()), tenant_id: "fixture".into(),
        warehouse_uri: scope.to_str().unwrap().into(), ..Default::default()
    }.encode_to_vec();
    let storage = unsafe { lance_ffi_storage_open(binding.as_ptr(), binding.len()) };
    assert!(!storage.is_null());
    // Exercise the actual original metadata-only page C ABI first. The
    // exact returned partition is the read unit; no fabricated split.
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
    let request = DatasetScanPartitionsRequest {
        catalog: Some(catalog), security: Some(SecurityContext {
            tenant_id: "fixture".into(), principal: "fixture-reader".into(), ..Default::default()
        }),
        dataset_uri: source.dataset_uri.clone(), version,
        physical_schema_sha256: source.physical_schema_sha256.clone(),
        deadline_epoch_ms: now + 60_000, page_size: 1,
        accepted_snapshot: Some(source.clone()), ..Default::default()
    }.encode_to_vec();
    let mut output = LanceCBuffer::empty();
    assert_eq!(unsafe { lance_ffi_scan_partitions(storage, request.as_ptr(), request.len(), &mut output) }, 0);
    let page_bytes = unsafe { std::slice::from_raw_parts(output.data, output.len) }.to_vec();
    let page = DatasetScanPartitionsResult::decode(page_bytes.as_slice()).unwrap();
    unsafe { lance_ffi_buffer_free(output); }
    assert_eq!(page.accepted_snapshot.as_ref(), Some(&source));
    assert_eq!(page.total_partitions, 1);
    assert!(!page.has_more);
    assert_eq!(page.partitions.len(), 1);
    let partition = page.partitions.into_iter().next().unwrap();
    assert_eq!(partition.partition_id, fragment_id);
    assert_eq!(partition.physical_rows, physical_rows);
    // The original external-deletion fixture cannot claim manifest-only
    // visibility, while the deletion-free manifest independently proves it.
    assert_eq!(partition.visible_rows, if positions_only { None } else { Some(physical_rows) });
    assert_eq!(partition.manifest_sha256, source.manifest_sha256);
    let split = FileSplitDetail {
        file_format: FileFormat::Lance as i32,
        read_unit: Some(ReadUnit::ScanPartition(partition)), ..Default::default()
    }.encode_to_vec();
    if export.is_some() {
        fs::write(scope.join("binding.pb"), &binding).unwrap();
        fs::write(scope.join("request.pb"), &request).unwrap();
        fs::write(scope.join("page.pb"), page_bytes).unwrap();
        fs::write(scope.join("split.pb"), &split).unwrap();
        fs::write(scope.join("dataset.txt"), format!("{}\n{version}\n", dataset.display())).unwrap();
    }
    let uri = CString::new(dataset.to_str().unwrap()).unwrap();
    let reader = unsafe { lance_ffi_reader_open(storage, uri.as_ptr(), version, split.as_ptr(), split.len(), 0) };
    assert!(!reader.is_null());
    unsafe { lance_ffi_storage_close(storage); }
    let columns = if positions_only { vec![CString::new(crate::scan_identity::POSITION).unwrap()] }
        else { vec![CString::new("id").unwrap(), CString::new(crate::scan_identity::POSITION).unwrap()] };
    let names: Vec<_> = columns.iter().map(|name| name.as_ptr()).collect();
    assert_eq!(unsafe { lance_ffi_reader_set_projection(reader, names.as_ptr(), names.len()) }, 0);
    let mut ids = Vec::new();
    let mut positions = Vec::new();
    loop {
        let mut array = ffi::FFI_ArrowArray::empty();
        let mut schema = FFI_ArrowSchema::empty();
        match unsafe { lance_ffi_reader_next(reader, &mut array, &mut schema, 1) } {
            1 => {
                let batch = RecordBatch::from(StructArray::from(unsafe { ffi::from_ffi(array, &schema) }.unwrap()));
                assert_eq!(batch.num_rows(), 1);
                let position_index = if positions_only {
                    assert_eq!(batch.num_columns(), 1);
                    0
                } else {
                    assert_eq!(batch.num_columns(), 2);
                    ids.push(batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0));
                    1
                };
                positions.push(batch.column(position_index).as_any().downcast_ref::<Int64Array>().unwrap().value(0));
            }
            0 => break,
            _ => panic!("Ordinary SDK read failed"),
        }
    }
    unsafe { lance_ffi_reader_close(reader); }
    if positions_only {
        assert!(ids.is_empty());
        assert_eq!(positions, [0, 2]);
    } else {
        assert_eq!(ids, [i64::MIN, 7, i64::MAX]);
        assert_eq!(positions, [0, 1, 2]);
    }
}
