//! Exercise the real selected C ABI against genuine historical Lance SDK files.
//! The in-memory callback owners represent already-selected local fixture bytes,
//! not a production storage provider or newly accepted catalog publication.
use super::*;
use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, AcceptedSourceSnapshotRef, CatalogExecutionBinding, Checksum,
        ExactObjectRevisionRef, LancePartitionReadReceipts,
    },
    joined_owner::native_owner::LanceCObjectStat,
    physical_file::legacy_digest,
    reader_output::ROW_POSITION,
};
use arrow_array::{ffi as arrow_ffi, Int64Array, RecordBatch, StructArray};
use arrow_schema::Schema;
use lance_io::object_store::ObjectStore as LanceStore;
use lance_table::io::{
    commit::{write_manifest_file_to_path, ManifestNamingScheme}, deletion::deletion_file_path,
    manifest::read_manifest,
};
use std::{
    collections::BTreeMap, ffi::c_void, fs, path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering}, time::{SystemTime, UNIX_EPOCH},
};

const ROOT: &str = "s3://fixture/warehouse/table";
const VERSION: &str = "local-fixture-1";
const SCOPE: [u8; 32] = [3; 32];

fn checksum(bytes: &[u8]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: Sha256::digest(bytes).to_vec() }
}

fn receipt(relative: &str, bytes: &[u8]) -> LanceReadObjectReceipt {
    LanceReadObjectReceipt {
        relative_path: relative.to_owned(),
        revision: Some(ExactObjectRevisionRef {
            provider: Provider::S3 as i32,
            scope_sha256: SCOPE.to_vec(),
            object_key: format!("warehouse/table/{relative}"),
            version_id: VERSION.to_owned(),
            size_bytes: Some(bytes.len() as u64),
        }),
        content_sha256: Some(checksum(bytes)),
    }
}

struct HostObject {
    bytes: Arc<[u8]>,
    closed: Arc<AtomicUsize>,
}

unsafe extern "C" fn stat(owner: *mut c_void, output: *mut LanceCObjectStat) -> i32 {
    let (Some(owner), Some(output)) = (unsafe { owner.cast::<HostObject>().as_ref() },
        unsafe { output.as_mut() }) else { return -1; };
    let mut value = LanceCObjectStat::default();
    value.size = owner.bytes.len() as u64;
    value.last_modified_seconds = 1_700_000_000;
    value.version[..VERSION.len()].copy_from_slice(VERSION.as_bytes());
    value.version_len = VERSION.len() as u32;
    *output = value;
    0
}
unsafe extern "C" fn read(owner: *mut c_void, offset: u64, dst: *mut u8, count: usize) -> i32 {
    let Some(owner) = (unsafe { owner.cast::<HostObject>().as_ref() }) else { return -1; };
    let Ok(offset) = usize::try_from(offset) else { return -1; };
    let Some(end) = offset.checked_add(count) else { return -1; };
    let Some(bytes) = owner.bytes.get(offset..end) else { return -1; };
    if dst.is_null() { return -1; }
    unsafe { std::slice::from_raw_parts_mut(dst, count) }.copy_from_slice(bytes);
    0
}
unsafe extern "C" fn cancel(_: *mut c_void) {}
unsafe extern "C" fn close(owner: *mut c_void) {
    let owner = unsafe { Box::from_raw(owner.cast::<HostObject>()) };
    owner.closed.fetch_add(1, Ordering::Relaxed);
}
fn callbacks(objects: &[Arc<[u8]>], closed: &Arc<AtomicUsize>) -> Vec<LanceCJoinedReadOwner> {
    objects.iter().map(|bytes| LanceCJoinedReadOwner {
        owner: Box::into_raw(Box::new(HostObject { bytes: bytes.clone(), closed: closed.clone() })).cast(),
        stat: Some(stat), read: Some(read), cancel: Some(cancel), close: Some(close),
    }).collect()
}

fn actual_fixture() -> (Vec<u8>, Vec<Arc<[u8]>>, Schema) {
    // Reuse the same official SDK historical input and survivor oracle already
    // generated for modern_managed_read_tests. No fabricated Lance format files.
    let fixture = PathBuf::from(std::env::var("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT").unwrap())
        .join("legacy-deleted-dataset");
    let store = LanceStore::local();
    let manifest_path = fs::read_dir(fixture.join("_versions")).unwrap().filter_map(|entry| {
        let path = entry.unwrap().path();
        let filename = path.file_name()?.to_str()?;
        (ManifestNamingScheme::V1.parse_version(filename) == Some(2)).then_some(path)
    }).next().unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let (partition, data, schema) = runtime.block_on(async {
        let mut manifest = read_manifest(&store, &Path::from_absolute_path(&manifest_path).unwrap(), None)
            .await.unwrap();
        assert_eq!(manifest.version, 2);
        assert!(manifest.base_paths.is_empty());
        assert_eq!(manifest.fragments.len(), 1);
        let fragment = &manifest.fragments[0];
        let partition_id = fragment.id;
        let physical_rows = fragment.physical_rows.unwrap() as u64;
        assert_eq!(physical_rows, 3);
        let mut original = BTreeMap::<String, Arc<[u8]>>::new();
        let deletion = fragment.deletion_file.as_ref().unwrap();
        assert!(!deletion.is_inline());
        let deletion_path = deletion_file_path(&Path::default(), fragment.id, deletion);
        let deletion_relative = deletion_path.as_ref().to_owned();
        original.insert(deletion_relative.clone(), fs::read(fixture.join(deletion_relative)).unwrap().into());
        assert_eq!(fragment.files.len(), 1);
        for file in &fragment.files {
            let relative = format!("data/{}", file.path);
            original.insert(relative.clone(), fs::read(fixture.join(relative)).unwrap().into());
        }
        let membership = "a".repeat(64);
        manifest.tag = Some(membership.clone());
        let schema = Schema::from(&manifest.schema);
        let schema_hash = Checksum { algorithm: Algorithm::Sha256 as i32,
            digest: legacy_digest(&schema).unwrap().to_vec() };
        let relative = format!("_pangrova/prepared/{membership}.manifest");
        let path = Path::parse(format!("warehouse/table/{relative}")).unwrap();
        let sdk = LanceStore::memory();
        write_manifest_file_to_path(&sdk, &mut manifest, None, &path, None).await.unwrap();
        let manifest_bytes: Arc<[u8]> = sdk.read_one_all(&path).await.unwrap().to_vec().into();
        let manifest_receipt = receipt(&relative, &manifest_bytes);
        let mut data = vec![manifest_bytes.clone()];
        let objects: Vec<_> = original.into_iter().map(|(relative, bytes)| {
            let receipt = receipt(&relative, &bytes);
            data.push(bytes);
            receipt
        }).collect();
        // Original inventory covers the one genuine data carrier and external
        // deletion vector. Projection asks for that carrier and row position.
        let membership_sha = Checksum { algorithm: Algorithm::Sha256 as i32,
            digest: membership_digest(ROOT, &SCOPE, &objects).unwrap().to_vec() };
        let source = AcceptedSourceSnapshotRef {
            catalog: Some(CatalogExecutionBinding {
                catalog_name: "lake".into(), connector_provider: "lance".into(),
                catalog_incarnation_id: "ordinary-fixture".into(), catalog_revision: 1,
                configuration_fingerprint: Some(checksum(b"local-fixture")),
            }),
            table_id: "fixture-table".into(), table_generation: 1, tenant_id: "fixture".into(),
            dataset_uri: ROOT.into(), version: 2, manifest_relative_path: relative,
            manifest_sha256: manifest_receipt.content_sha256.clone(), physical_schema_sha256: Some(schema_hash.clone()),
            size_bytes: manifest_bytes.len() as u64, naming_scheme: "V1".into(), membership_id: membership,
            accepted_origin_catalog_revision: 1, exact_revision_scope_sha256: SCOPE.to_vec(),
        };
        let partition = ScanPartitionDetail {
            partition_id, physical_rows, manifest_sha256: source.manifest_sha256.clone(),
            physical_schema_sha256: Some(schema_hash), accepted_snapshot: Some(source),
            exact_read_receipts: Some(LancePartitionReadReceipts {
                manifest: Some(manifest_receipt), selected_membership_sha256: Some(membership_sha.clone()),
                complete_data_objects: objects.len() as u64, complete_membership_sha256: Some(membership_sha),
                objects, physical_projection: vec!["id".into(), ROW_POSITION.into()],
            }),
            visible_rows: None,
        };
        (partition.encode_to_vec(), data, schema)
    });
    (partition, data, schema)
}

fn output(reader: *mut LanceCSelectedPartition) -> Option<RecordBatch> {
    let mut array = FFI_ArrowArray::empty();
    let mut schema = FFI_ArrowSchema::empty();
    match unsafe { lance_ffi_selected_partition_next(reader, 1, &mut array, &mut schema) } {
        1 => {
            let declared = Arc::new(Schema::try_from(&schema).unwrap());
            let data = unsafe { arrow_ffi::from_ffi(array, &schema) }.unwrap();
            Some(RecordBatch::from(StructArray::from(data)).with_schema(declared).unwrap())
        }
        0 => None,
        _ => panic!("Selected SDK data read failed"),
    }
}

pub(crate) fn actual_host_selected_partition_reads_original_values_and_retains_arrow_after_close() {
    let (partition, data, original_schema) = actual_fixture();
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    assert_eq!(lance_ffi_selected_read_abi_version(), 1);
    let task = lance_ffi_selected_read_task_open(now + 60_000, 1_048_576, METADATA_BUDGET,
        MAX_DECODED_BYTES as u64);
    assert!(!task.is_null());
    let closed = Arc::new(AtomicUsize::new(0));
    let open = || {
        let mut owners = callbacks(&data, &closed);
        let cursor = unsafe { lance_ffi_selected_partition_open(task, partition.as_ptr(), partition.len(),
            owners.as_mut_ptr(), owners.len()) };
        assert!(!cursor.is_null(), "Official selected partition must open");
        assert!(owners.iter().all(|slot| slot.owner.is_null() && slot.close.is_none()));
        cursor
    };
    let first = open();
    let second = open();
    let mut schema = FFI_ArrowSchema::empty();
    assert_eq!(unsafe { lance_ffi_selected_partition_schema(first, &mut schema) }, 0);
    assert_eq!(Schema::try_from(&schema).unwrap(), original_schema);
    let retained = output(first).unwrap();
    unsafe { lance_ffi_selected_partition_close(first); }
    assert_eq!(closed.load(Ordering::Relaxed), data.len());
    let first_row = output(second).unwrap();
    assert_eq!(retained, first_row);
    let second_row = output(second).unwrap();
    assert!(output(second).is_none());
    assert_eq!(first_row.num_rows(), 1);
    assert_eq!(second_row.num_rows(), 1);
    assert_eq!(first_row.num_columns(), 2);
    let value = |batch: &RecordBatch, index: usize| batch.column(index).as_any()
        .downcast_ref::<Int64Array>().unwrap().value(0);
    // Independent original official Dataset oracle, including deleted
    // physical row 1 and stable original positions on the surviving rows.
    assert_eq!([value(&first_row, 0), value(&second_row, 0)], [i64::MIN, i64::MAX]);
    assert_eq!([value(&first_row, 1), value(&second_row, 1)], [0, 2]);
    assert_eq!(unsafe { lance_ffi_selected_read_task_close(task) }, 0);
    unsafe { lance_ffi_selected_partition_close(second); }
    assert_eq!(closed.load(Ordering::Relaxed), data.len() * 2);
    assert_eq!(value(&retained, 0), i64::MIN);
}
