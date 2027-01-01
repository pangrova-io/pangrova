//! Exercise the real selected C ABI against genuine historical Lance SDK files.
//! The in-memory callback owners represent already-selected local fixture bytes,
//! not a production storage provider or newly accepted catalog publication.
use super::*;
use crate::{
    canonical::pangrova::protocol::v2::{
        checksum::Algorithm, exact_object_revision_ref::Provider, AcceptedSourceSnapshotRef, CatalogExecutionBinding, Checksum,
        ExactObjectRevisionRef, LancePartitionReadReceipts, LanceReadObjectReceipt,
    },
    read::physical_file::legacy_digest,
    read::reader_output::ROW_POSITION,
};
use arrow_array::{ffi as arrow_ffi, Int64Array, RecordBatch, StructArray};
use arrow_schema::Schema;
use lance_io::object_store::ObjectStore as LanceStore;
use lance_table::io::{
    commit::{write_manifest_file_to_path, ManifestNamingScheme}, deletion::deletion_file_path,
    manifest::read_manifest,
};
use std::{
    collections::BTreeMap, fs, path::PathBuf, time::{SystemTime, UNIX_EPOCH},
};

#[cfg(not(feature = "native-owner-fixtures"))]
use crate::storage::joined_owner::native_owner::LanceCObjectStat;
#[cfg(not(feature = "native-owner-fixtures"))]
use std::{ffi::c_void, sync::atomic::{AtomicUsize, Ordering}};

const ROOT: &str = "s3://bucket/warehouse/table.lance";
const VERSION: &str = "local-fixture-1";
// Original shared ManagedSource scope from ExactObjectRouteTest (S3).
const SCOPE: [u8; 32] = [0x56, 0xaa, 0xf9, 0x5b, 0x68, 0x11, 0xe8, 0x3b, 0x88, 0xdb, 0xb1, 0xda, 0xd2, 0x73, 0xdc, 0xa2, 0x9b, 0x8f, 0x86, 0x58, 0x25, 0xea, 0x43, 0x3b, 0xe3, 0x04, 0x9c, 0x6b, 0x9a, 0x46, 0x80, 0x4c];

fn checksum(bytes: &[u8]) -> Checksum {
    Checksum { algorithm: Algorithm::Sha256 as i32, digest: Sha256::digest(bytes).to_vec() }
}

fn receipt(relative: &str, bytes: &[u8]) -> LanceReadObjectReceipt {
    LanceReadObjectReceipt {
        relative_path: relative.to_owned(),
        revision: Some(ExactObjectRevisionRef {
            provider: Provider::S3 as i32,
            scope_sha256: SCOPE.to_vec(),
            object_key: format!("warehouse/table.lance/{relative}"),
            version_id: VERSION.to_owned(),
            size_bytes: Some(bytes.len() as u64),
        }),
        content_sha256: Some(checksum(bytes)),
    }
}

#[cfg(not(feature = "native-owner-fixtures"))]
struct HostObject {
    bytes: Arc<[u8]>,
    closed: Arc<AtomicUsize>,
}

#[cfg(not(feature = "native-owner-fixtures"))]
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
#[cfg(not(feature = "native-owner-fixtures"))]
unsafe extern "C" fn read(owner: *mut c_void, offset: u64, dst: *mut u8, count: usize) -> i32 {
    let Some(owner) = (unsafe { owner.cast::<HostObject>().as_ref() }) else { return -1; };
    let Ok(offset) = usize::try_from(offset) else { return -1; };
    let Some(end) = offset.checked_add(count) else { return -1; };
    let Some(bytes) = owner.bytes.get(offset..end) else { return -1; };
    if dst.is_null() { return -1; }
    unsafe { std::slice::from_raw_parts_mut(dst, count) }.copy_from_slice(bytes);
    0
}
#[cfg(not(feature = "native-owner-fixtures"))]
unsafe extern "C" fn cancel(_: *mut c_void) {}
#[cfg(not(feature = "native-owner-fixtures"))]
unsafe extern "C" fn close(owner: *mut c_void) {
    let owner = unsafe { Box::from_raw(owner.cast::<HostObject>()) };
    owner.closed.fetch_add(1, Ordering::Relaxed);
}
#[cfg(not(feature = "native-owner-fixtures"))]
fn callbacks(objects: &[Arc<[u8]>], closed: &Arc<AtomicUsize>) -> Vec<LanceCJoinedReadOwner> {
    objects.iter().map(|bytes| LanceCJoinedReadOwner {
        owner: Box::into_raw(Box::new(HostObject { bytes: bytes.clone(), closed: closed.clone() })).cast(),
        stat: Some(stat), read: Some(read), cancel: Some(cancel), close: Some(close),
    }).collect()
}

// The optional linked Native fixture uses the actual C++ Worker owner and
// shared StorageReadLease instead of the transport-free Rust callbacks.
// Both branches consume the exact same actual SDK fixture and C ABI cursor.
#[cfg(feature = "native-owner-fixtures")]
pub(crate) mod native_host {
    use super::{Arc, LanceCJoinedReadOwner, arrow_ffi};
    use std::{ffi::c_void, ptr};

    #[repr(C)]
    struct Bytes {
        bytes: *const u8,
        length: usize,
    }
    #[repr(C)]
    #[derive(Default)]
    pub(crate) struct Facts {
        pub(crate) metadata_calls: u64,
        pub(crate) payload_calls: u64,
        pub(crate) requested_bytes: u64,
        pub(crate) returned_bytes: u64,
        pub(crate) active: u64,
        pub(crate) closed: u64,
        pub(crate) stopped: u64,
    }
    unsafe extern "C" {
        fn pangrova_selected_owner_fixture_create(partition: *const u8, partition_len: usize,
            data: *const Bytes, count: usize, deadline_epoch_ms: u64, out: *mut *mut c_void) -> i32;
        fn pangrova_selected_s3_owner_fixture_create(partition: *const u8, partition_len: usize,
            binding: *const u8, binding_len: usize, deadline_epoch_ms: u64, out: *mut *mut c_void) -> i32;
        fn pangrova_selected_owner_fixture_slots(task: *mut c_void, out: *mut LanceCJoinedReadOwner,
            count: usize) -> i32;
        fn pangrova_selected_owner_fixture_require_active(task: *mut c_void) -> i32;
        fn pangrova_selected_owner_fixture_facts(task: *mut c_void, out: *mut Facts) -> i32;
        fn pangrova_selected_owner_fixture_close(task: *mut c_void) -> i32;
        fn pangrova_selected_reader_fixture_open(task: *mut c_void, row_bound: u64,
            metadata_bytes: u64, decoded_bytes: u64, cursor: *mut *mut c_void) -> i32;
        fn pangrova_selected_reader_fixture_schema(cursor: *mut c_void, schema: *mut arrow_ffi::FFI_ArrowSchema) -> i32;
        fn pangrova_selected_reader_fixture_next(cursor: *mut c_void, max_rows: u64,
            array: *mut arrow_ffi::FFI_ArrowArray, schema: *mut arrow_ffi::FFI_ArrowSchema) -> i32;
        fn pangrova_selected_reader_fixture_close(cursor: *mut c_void);
    }
    pub(crate) struct Task {
        owner: *mut c_void,
        count: usize,
    }
    impl Task {
        pub(crate) fn create(partition: &[u8], data: &[Arc<[u8]>], deadline: u64) -> Self {
            let bytes = data.iter().map(|member| Bytes {
                bytes: member.as_ptr(), length: member.len(),
            }).collect::<Vec<_>>();
            let mut owner = ptr::null_mut();
            assert_eq!(unsafe { pangrova_selected_owner_fixture_create(partition.as_ptr(), partition.len(),
                bytes.as_ptr(), bytes.len(), deadline, &mut owner) }, 0);
            assert!(!owner.is_null());
            Self { owner, count: data.len() }
        }
        pub(crate) fn create_s3(partition: &[u8], binding: &[u8], deadline: u64, count: usize) -> Self {
            let mut owner = ptr::null_mut();
            assert_eq!(unsafe { pangrova_selected_s3_owner_fixture_create(partition.as_ptr(), partition.len(),
                binding.as_ptr(), binding.len(), deadline, &mut owner) }, 0);
            assert!(!owner.is_null());
            Self { owner, count }
        }
        pub(crate) fn callbacks(&self) -> Vec<LanceCJoinedReadOwner> {
            let mut slots = (0..self.count).map(|_| LanceCJoinedReadOwner {
                owner: ptr::null_mut(), stat: None, read: None, cancel: None, close: None,
            }).collect::<Vec<_>>();
            assert_eq!(unsafe { pangrova_selected_owner_fixture_slots(self.owner,
                slots.as_mut_ptr(), slots.len()) }, 0);
            slots
        }
        pub(super) fn selected_reader(&self, row_bound: u64, metadata_bytes: u64,
            decoded_bytes: u64) -> SelectedReader {
            let mut cursor = ptr::null_mut();
            assert_eq!(unsafe { pangrova_selected_reader_fixture_open(self.owner, row_bound,
                metadata_bytes, decoded_bytes, &mut cursor) }, 0);
            assert!(!cursor.is_null());
            SelectedReader(cursor)
        }
        pub(crate) fn require_active(&self) {
            assert_eq!(unsafe { pangrova_selected_owner_fixture_require_active(self.owner) }, 0);
        }
        pub(crate) fn facts(&self) -> Facts {
            let mut result = Facts::default();
            assert_eq!(unsafe { pangrova_selected_owner_fixture_facts(self.owner, &mut result) }, 0);
            result
        }
        pub(crate) fn finish(&mut self) {
            let owner = std::mem::replace(&mut self.owner, ptr::null_mut());
            assert_eq!(unsafe { pangrova_selected_owner_fixture_close(owner) }, 0);
        }
    }
    pub(super) struct SelectedReader(*mut c_void);
    impl SelectedReader {
        pub(super) fn schema(&self) -> arrow_ffi::FFI_ArrowSchema {
            let mut schema = arrow_ffi::FFI_ArrowSchema::empty();
            assert_eq!(unsafe { pangrova_selected_reader_fixture_schema(self.0, &mut schema) }, 0);
            schema
        }
        pub(super) fn next(&mut self) -> Option<super::RecordBatch> {
            let mut array = arrow_ffi::FFI_ArrowArray::empty();
            let mut schema = arrow_ffi::FFI_ArrowSchema::empty();
            match unsafe { pangrova_selected_reader_fixture_next(self.0, 1, &mut array, &mut schema) } {
                1 => {
                    let declared = Arc::new(super::Schema::try_from(&schema).unwrap());
                    let data = unsafe { arrow_ffi::from_ffi(array, &schema) }.unwrap();
                    Some(super::RecordBatch::from(super::StructArray::from(data)).with_schema(declared).unwrap())
                }
                0 => None,
                _ => panic!("Original C++ selected reader failed"),
            }
        }
    }
    impl Drop for SelectedReader {
        fn drop(&mut self) { unsafe { pangrova_selected_reader_fixture_close(self.0); } }
    }
    impl Drop for Task {
        fn drop(&mut self) {
            if !self.owner.is_null() {
                let _ = unsafe { pangrova_selected_owner_fixture_close(self.owner) };
            }
        }
    }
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
        let path = Path::parse(format!("warehouse/table.lance/{relative}")).unwrap();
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
            closure_profile: 0,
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
        let partition = ScanPartitionDetail { ordinary_lance_scalar_read:None, ordinary_lance_scalar_pin:Vec::new(), protected_lance_scalar_read: None, protected_lance_sql_pin: Vec::new(), lance_quality_read:None, lance_quality_pin:Vec::new(), external_lance: None,
            partition_id, physical_rows, manifest_sha256: source.manifest_sha256.clone(),
            physical_schema_sha256: Some(schema_hash), accepted_snapshot: Some(source),
            exact_read_receipts: Some(LancePartitionReadReceipts {
            closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],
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

#[cfg(not(feature = "native-owner-fixtures"))]
#[test]
fn actual_host_scalar_index_c_abi_projects_original_stable_rows() {
    check_single_scalar_index_read(ROOT, Provider::S3);
}

#[cfg(not(feature = "native-owner-fixtures"))]
#[test]
fn actual_host_oss_scalar_index_c_abi_projects_original_stable_rows() {
    check_single_scalar_index_read("oss://bucket/warehouse/table.lance", Provider::Oss);
}

#[cfg(not(feature = "native-owner-fixtures"))]
fn check_single_scalar_index_read(uri: &str, provider: Provider) {
    // Positive local fixture only: actual official SDK data + index bytes from
    // its historical stable table. No production transport or catalog proof.
    let root = PathBuf::from(std::env::var("PANGROVA_LANCE_PARTITION_FIXTURE_ROOT").unwrap())
        .join("stable-btree");
    let inventory: serde_json::Value = serde_json::from_slice(
        &fs::read(root.join("index-inventory-fixtures.json")).unwrap()).unwrap();
    let fixture = &inventory[1];
    let directory = root.join(fixture["root"].as_str().unwrap());
    let manifest_path = directory.join(fixture["manifest"]["path"].as_str().unwrap());
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let (accepted, receipts, data, field, segment_uuid) = runtime.block_on(async {
        use lance_table::io::{commit::ManifestLocation, manifest::read_manifest_indexes};
        let store = LanceStore::local();
        let path = Path::from_absolute_path(&manifest_path).unwrap();
        let mut manifest = read_manifest(&store, &path, None).await.unwrap();
        let location = ManifestLocation { version: manifest.version, path,
            size: Some(fs::metadata(&manifest_path).unwrap().len()), naming_scheme: ManifestNamingScheme::V2,
            e_tag: None, identity: None, last_modified: None };
        let indices = read_manifest_indexes(&store, &location, &manifest).await.unwrap();
        assert!(manifest.uses_stable_row_ids());
        assert_eq!(indices.len(), 1);
        let index = &indices[0];
        let field = index.fields[0];
        let segment_uuid = index.uuid.as_bytes().to_vec();
        let mut original = BTreeMap::<String, Arc<[u8]>>::new();
        for fragment in manifest.fragments.iter() {
            for file in &fragment.files {
                let relative = format!("data/{}", file.path);
                assert!(original.insert(relative.clone(), fs::read(directory.join(relative)).unwrap().into()).is_none());
            }
        }
        for file in index.files.as_ref().unwrap() {
            let relative = format!("_indices/{}/{}", index.uuid, file.path);
            let bytes = fs::read(directory.join(&relative)).unwrap();
            assert_eq!(bytes.len() as u64, file.size_bytes);
            assert!(original.insert(relative, bytes.into()).is_none());
        }
        let membership = "b".repeat(64);
        manifest.tag = Some(membership.clone());
        let schema = Schema::from(&manifest.schema);
        let physical_schema_sha256 = Checksum { algorithm: Algorithm::Sha256 as i32,
            digest: legacy_digest(&schema).unwrap().to_vec() };
        let relative = format!("_pangrova/prepared/{membership}.manifest");
        let path = Path::parse(format!("warehouse/table.lance/{relative}")).unwrap();
        let sdk = LanceStore::memory();
        write_manifest_file_to_path(&sdk, &mut manifest, Some(indices), &path, None).await.unwrap();
        let manifest_bytes: Arc<[u8]> = sdk.read_one_all(&path).await.unwrap().to_vec().into();
        let original_receipt = |path: &str, bytes: &[u8]| {
            let mut object = receipt(path, bytes);
            object.revision.as_mut().unwrap().provider = provider as i32;
            object
        };
        let manifest_receipt = original_receipt(&relative, &manifest_bytes);
        let mut data = vec![manifest_bytes];
        let objects = original.into_iter().map(|(relative, bytes)| {
            let exact = original_receipt(&relative, &bytes);
            data.push(bytes);
            exact
        }).collect::<Vec<_>>();
        let membership_sha = Checksum { algorithm: Algorithm::Sha256 as i32,
            digest: membership_digest(uri, &SCOPE, &objects).unwrap().to_vec() };
        let accepted = AcceptedSourceSnapshotRef {
            closure_profile: 0,
            catalog: Some(CatalogExecutionBinding { catalog_name: "lake".into(), connector_provider: "lance".into(),
                catalog_incarnation_id: "ordinary-fixture".into(), catalog_revision: 1,
                configuration_fingerprint: Some(checksum(b"local-fixture")) }),
            table_id: "fixture-table".into(), table_generation: 1, tenant_id: "fixture".into(), dataset_uri: uri.into(),
            version: manifest.version, manifest_relative_path: relative, manifest_sha256: manifest_receipt.content_sha256.clone(),
            physical_schema_sha256: Some(physical_schema_sha256), size_bytes: data[0].len() as u64,
            naming_scheme: "V2".into(), membership_id: membership, accepted_origin_catalog_revision: 1,
            exact_revision_scope_sha256: SCOPE.to_vec(),
        };
        let receipts = LancePartitionReadReceipts { closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],  manifest: Some(manifest_receipt),
            selected_membership_sha256: Some(membership_sha.clone()), complete_data_objects: objects.len() as u64,
            complete_membership_sha256: Some(membership_sha), objects,
            physical_projection: vec!["payload".into(), "key".into()] };
        (accepted, receipts, data, field, segment_uuid)
    });
    let closed = Arc::new(AtomicUsize::new(0));
    let mut metadata_owner = callbacks(&data[..1], &closed);
    let manifest_only = LancePartitionReadReceipts { closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],  manifest: receipts.manifest.clone(),
        selected_membership_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32,
            digest: membership_digest(uri, &SCOPE, &[]).unwrap().to_vec() }),
        complete_data_objects: receipts.complete_data_objects,
        complete_membership_sha256: receipts.complete_membership_sha256.clone(),
        objects: Vec::new(), physical_projection: Vec::new() };
    let plan = LanceScalarIndexReadPlanRequest { accepted_snapshot: Some(accepted.clone()), manifest_only: Some(manifest_only),
        field_id: Some(field), physical_projection: receipts.physical_projection.clone(), deadline_epoch_ms: now + 60_000,
        metadata_budget_bytes: METADATA_BUDGET, max_index_contributors: None, exact_residual: false }.encode_to_vec();
    let mut result = LanceCBuffer::empty();
    assert_eq!(unsafe { lance_ffi_plan_scalar_index_read(plan.as_ptr(), plan.len(), metadata_owner.as_mut_ptr(), &mut result) }, 0);
    assert!(metadata_owner[0].owner.is_null());
    assert_eq!(closed.load(Ordering::Relaxed), 1);
    let planned = LanceScalarIndexReadPlanResult::decode(unsafe { std::slice::from_raw_parts(result.data, result.len) }).unwrap();
    unsafe { crate::ffi::storage::lance_ffi_buffer_free(result) };
    assert!(planned.sdk_joined);
    assert_eq!(planned.segment_uuid, segment_uuid);
    assert_eq!(planned.physical_rows, 514);
    assert_eq!(planned.objects.iter().map(|object| object.relative_path.as_str()).collect::<Vec<_>>(),
        receipts.objects.iter().map(|object| object.relative_path.as_str()).collect::<Vec<_>>());
    let task = lance_ffi_selected_read_task_open(now + 60_000, 4096, METADATA_BUDGET, MAX_DECODED_BYTES as u64);
    assert!(!task.is_null());
    let request = LanceScalarIndexReadSelection { accepted_snapshot: Some(accepted), field_id: Some(field), segment_uuid,
        equals_i64: Some(42), physical_rows: planned.physical_rows, exact_read_receipts: Some(receipts),
        field_name: planned.field_name, contributor_uuids: Vec::new(), residual_coverage_sha256: Vec::new() }.encode_to_vec();
    let mut owners = callbacks(&data, &closed);
    let cursor = unsafe { lance_ffi_selected_scalar_open(task, request.as_ptr(), request.len(), owners.as_mut_ptr(), owners.len()) };
    assert!(!cursor.is_null());
    assert!(owners.iter().all(|slot| slot.owner.is_null()));
    let mut schema = FFI_ArrowSchema::empty();
    assert_eq!(unsafe { lance_ffi_selected_partition_schema(cursor, &mut schema) }, 0);
    assert_eq!(Schema::try_from(&schema).unwrap().fields().len(), 2);
    let mut retained = Vec::new();
    while let Some(batch) = output(cursor) { retained.push(batch); }
    unsafe { lance_ffi_selected_partition_close(cursor) };
    assert_eq!(unsafe { lance_ffi_selected_read_task_close(task) }, 0);
    assert_eq!(closed.load(Ordering::Relaxed), data.len() + 1);
    let actual = retained.iter().map(|batch| {
        assert_eq!(batch.num_columns(), 2);
        assert_eq!(batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 42);
        batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)
    }).collect::<Vec<_>>();
    let mut expected = fixture["index_match_rows"].as_array().unwrap().iter()
        .filter(|row| row["key"].as_i64() == Some(42)).map(|row| (row["_rowaddr"].as_u64().unwrap(), row["payload"].as_i64().unwrap()))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(actual, expected.into_iter().map(|(_, payload)| payload).collect::<Vec<_>>());
}

#[cfg(all(feature = "qualification", not(feature = "native-owner-fixtures")))]
pub(crate) fn exercise_exact_multi_scalar_abi(
    version: u64,
    field_id: i32,
    schema_sha: [u8; 32],
    manifest_bytes: Arc<[u8]>,
    files: BTreeMap<String, Arc<[u8]>>,
    expected_roster: Vec<Vec<u8>>,
    exact_residual: bool,
) {
    let membership = "a".repeat(64);
    let relative = format!("_pangrova/prepared/{membership}.manifest");
    let manifest = receipt(&relative, &manifest_bytes);
    let accepted = AcceptedSourceSnapshotRef {
            closure_profile: 0,
        catalog: Some(CatalogExecutionBinding { catalog_name: "lake".into(), connector_provider: "lance".into(),
            catalog_incarnation_id: "exact-roster-fixture".into(), catalog_revision: 1,
            configuration_fingerprint: Some(checksum(b"local-fixture")) }),
        table_id: "fixture-table".into(), table_generation: 1, tenant_id: "fixture".into(), dataset_uri: ROOT.into(),
        version, manifest_relative_path: relative, manifest_sha256: manifest.content_sha256.clone(),
        physical_schema_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32, digest: schema_sha.into() }),
        size_bytes: manifest_bytes.len() as u64, naming_scheme: "V2".into(), membership_id: membership,
        accepted_origin_catalog_revision: 1, exact_revision_scope_sha256: SCOPE.to_vec(),
    };
    let objects = files.iter().map(|(key, bytes)| receipt(key, bytes)).collect::<Vec<_>>();
    let complete = Checksum { algorithm: Algorithm::Sha256 as i32,
        digest: membership_digest(ROOT, &SCOPE, &objects).unwrap().to_vec() };
    let projection = vec!["payload".into(), "key".into()];
    let manifest_only = LancePartitionReadReceipts {
            closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],
        manifest: Some(manifest.clone()),
        selected_membership_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32,
            digest: membership_digest(ROOT, &SCOPE, &[]).unwrap().to_vec() }),
        complete_data_objects: objects.len() as u64, complete_membership_sha256: Some(complete.clone()),
        objects: Vec::new(), physical_projection: Vec::new(),
    };
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    let closed = Arc::new(AtomicUsize::new(0));
    let mut metadata_owner = callbacks(&[manifest_bytes.clone()], &closed);
    let request = LanceScalarIndexReadPlanRequest { accepted_snapshot: Some(accepted.clone()),
        manifest_only: Some(manifest_only), field_id: Some(field_id), physical_projection: projection.clone(),
        deadline_epoch_ms: now + 60_000, metadata_budget_bytes: METADATA_BUDGET,
        max_index_contributors: Some(expected_roster.len() as u32), exact_residual }.encode_to_vec();
    let mut response = LanceCBuffer::empty();
    let plan_scalar = if exact_residual { lance_ffi_plan_exact_residual_scalar_index_read }
        else if expected_roster.len() == 3 { lance_ffi_plan_exact_three_scalar_index_read }
        else { lance_ffi_plan_exact_two_scalar_index_read };
    assert_eq!(unsafe { plan_scalar(
        request.as_ptr(), request.len(), metadata_owner.as_mut_ptr(), &mut response) }, 0);
    let plan = LanceScalarIndexReadPlanResult::decode(
        unsafe { std::slice::from_raw_parts(response.data, response.len) }).unwrap();
    unsafe { crate::ffi::storage::lance_ffi_buffer_free(response) };
    assert!(plan.sdk_joined);
    assert!(plan.segment_uuid.is_empty());
    assert!(metadata_owner[0].owner.is_null());
    assert_eq!(plan.contributor_uuids, expected_roster);
    assert_eq!(plan.physical_rows, if exact_residual || expected_roster.len() == 3 { 6 } else { 4 });
    assert_eq!(plan.residual_coverage_sha256.len(), if exact_residual { 32 } else { 0 });
    assert_eq!(plan.objects.iter().map(|item| &item.relative_path).collect::<Vec<_>>(),
        files.keys().collect::<Vec<_>>());
    let receipts = LancePartitionReadReceipts {
            closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],
        manifest: Some(manifest), selected_membership_sha256: Some(complete.clone()),
        complete_data_objects: objects.len() as u64, complete_membership_sha256: Some(complete), objects,
        physical_projection: projection,
    };
    let selection = LanceScalarIndexReadSelection {
        accepted_snapshot: Some(accepted), field_id: Some(field_id), segment_uuid: Vec::new(),
        contributor_uuids: plan.contributor_uuids, equals_i64: Some(7), physical_rows: plan.physical_rows,
        exact_read_receipts: Some(receipts), field_name: plan.field_name,
        residual_coverage_sha256: plan.residual_coverage_sha256,
    }.encode_to_vec();
    let mut bytes = vec![manifest_bytes];
    bytes.extend(files.into_values());
    let mut owners = callbacks(&bytes, &closed);
    let task = lance_ffi_selected_read_task_open(now + 60_000, 4096, METADATA_BUDGET, MAX_DECODED_BYTES as u64);
    assert!(!task.is_null());
    let selected_open = if exact_residual { lance_ffi_selected_exact_residual_scalar_open }
        else if expected_roster.len() == 3 { lance_ffi_selected_exact_three_scalar_open }
        else { lance_ffi_selected_exact_two_scalar_open };
    let cursor = unsafe { selected_open(
        task, selection.as_ptr(), selection.len(), owners.as_mut_ptr(), owners.len()) };
    assert!(!cursor.is_null());
    assert!(owners.iter().all(|slot| slot.owner.is_null()));
    let mut payloads = Vec::new();
    while let Some(batch) = output(cursor) {
        let data = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let keys = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(keys.values().iter().all(|key| *key == 7));
        payloads.extend_from_slice(data.values().as_ref());
    }
    unsafe { lance_ffi_selected_partition_close(cursor) };
    assert_eq!(unsafe { lance_ffi_selected_read_task_close(task) }, 0);
    assert_eq!(closed.load(Ordering::Relaxed), bytes.len() + 1);
    let expected: &[i64] = if exact_residual || expected_roster.len() == 3 { &[10, 20, 30] } else { &[10, 20] };
    assert_eq!(payloads.as_slice(), expected);
}

#[cfg(not(feature = "native-owner-fixtures"))]
#[test]
fn actual_host_official_index_c_abi_returns_original_ranked_values() {
    // Positive local fixture only: actual official SDK data + index bytes from
    // its historical stable table. No production S3 provider or catalog proof.
    use crate::canonical::pangrova::protocol::v2::{
        LanceIvfFlatL2Spec, LanceUtf8Bm25Spec, LanceOfficialIndexSpec, lance_official_index_spec::Kind,
        LanceOfficialIndexQuery, LanceOfficialVectorL2Query, LanceOfficialBm25MatchQuery,
        lance_official_index_query::Operation,
    };
    use crate::table::snapshot::index_query::official_index_details_sha256;
    let root = PathBuf::from(std::env::var("PANGROVA_LANCE_OFFICIAL_SEARCH_FIXTURE_ROOT").unwrap());
    let inventory: serde_json::Value = serde_json::from_slice(
        &fs::read(root.join("official-search-evidence.json")).unwrap()).unwrap();
    for (number, field_name, score_name, kind, operation, oracle) in [
        (0usize, "embedding", "_distance", Kind::Vector(LanceIvfFlatL2Spec { dimensions: 4 }),
            Operation::Vector(LanceOfficialVectorL2Query { values: vec![800.25, 0.0, 0.0, 0.0], k: 4 }),
            "vector_hits"),
        (1usize, "body", "_score", Kind::Text(LanceUtf8Bm25Spec { tokenizer_profile: 1 }),
            Operation::Text(LanceOfficialBm25MatchQuery { text: "orchid".into(), limit: 512 }),
            "full_text_hits"),
    ] {
        let spec = LanceOfficialIndexSpec { kind: Some(kind), row_domain: 1 };
        let fixture = &inventory["read_snapshots"][number];
        let directory = root.join(fixture["root"].as_str().unwrap());
        let manifest_path = directory.join(fixture["manifest"]["path"].as_str().unwrap());
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let (accepted, receipts, data, field, segment_uuid, details) = runtime.block_on(async {
            use lance_table::io::{commit::ManifestLocation, manifest::read_manifest_indexes};
            let store = LanceStore::local();
            let path = Path::from_absolute_path(&manifest_path).unwrap();
            let mut manifest = read_manifest(&store, &path, None).await.unwrap();
            let location = ManifestLocation { version: manifest.version, path,
                size: Some(fs::metadata(&manifest_path).unwrap().len()), naming_scheme: ManifestNamingScheme::V2,
                e_tag: None, identity: None, last_modified: None };
            let indices = read_manifest_indexes(&store, &location, &manifest).await.unwrap();
            assert!(manifest.uses_stable_row_ids());
            let field = manifest.schema.fields.iter().find(|field| field.name == field_name).unwrap().id;
            let index = indices.iter().find(|index| index.fields == vec![field]).unwrap();
            let segment_uuid = index.uuid.as_bytes().to_vec();
            let details = official_index_details_sha256(index).unwrap();
            let mut original = BTreeMap::<String, (Arc<[u8]>, bool)>::new();
            for fragment in manifest.fragments.iter() {
                for file in &fragment.files {
                    let relative = format!("data/{}", file.path);
                    assert!(original.insert(relative.clone(), (fs::read(directory.join(relative)).unwrap().into(), true)).is_none());
                }
            }
            for other in &indices {
                for file in other.files.as_ref().unwrap() {
                    let relative = format!("_indices/{}/{}", other.uuid, file.path);
                    let bytes = fs::read(directory.join(&relative)).unwrap();
                    assert_eq!(bytes.len() as u64, file.size_bytes);
                    assert!(original.insert(relative, (bytes.into(), other.uuid == index.uuid)).is_none());
                }
            }
            let complete = original.iter().map(|(path, (bytes, _))| receipt(path, bytes)).collect::<Vec<_>>();
            let complete_hash = Checksum { algorithm: Algorithm::Sha256 as i32,
                digest: membership_digest(ROOT, &SCOPE, &complete).unwrap().to_vec() };
            let membership = "e".repeat(64);
            manifest.tag = Some(membership.clone());
            let schema = Schema::from(&manifest.schema);
            let physical_schema_sha256 = Checksum { algorithm: Algorithm::Sha256 as i32,
                digest: legacy_digest(&schema).unwrap().to_vec() };
            let relative = format!("_pangrova/prepared/{membership}.manifest");
            let path = Path::parse(format!("warehouse/table.lance/{relative}")).unwrap();
            let sdk = LanceStore::memory();
            write_manifest_file_to_path(&sdk, &mut manifest, Some(indices), &path, None).await.unwrap();
            let manifest_bytes: Arc<[u8]> = sdk.read_one_all(&path).await.unwrap().to_vec().into();
            let manifest_receipt = receipt(&relative, &manifest_bytes);
            let mut data = vec![manifest_bytes];
            let objects = original.into_iter().filter_map(|(relative, (bytes, selected))| {
                if !selected { return None; }
                let exact = receipt(&relative, &bytes);
                data.push(bytes);
                Some(exact)
            }).collect::<Vec<_>>();
            let membership_sha = Checksum { algorithm: Algorithm::Sha256 as i32,
                digest: membership_digest(ROOT, &SCOPE, &objects).unwrap().to_vec() };
            let accepted = AcceptedSourceSnapshotRef {
            closure_profile: 0,
                catalog: Some(CatalogExecutionBinding { catalog_name: "lake".into(), connector_provider: "lance".into(),
                    catalog_incarnation_id: "ordinary-fixture".into(), catalog_revision: 1,
                    configuration_fingerprint: Some(checksum(b"local-fixture")) }),
                table_id: "fixture-table".into(), table_generation: 1, tenant_id: "fixture".into(), dataset_uri: ROOT.into(),
                version: manifest.version, manifest_relative_path: relative, manifest_sha256: manifest_receipt.content_sha256.clone(),
                physical_schema_sha256: Some(physical_schema_sha256), size_bytes: data[0].len() as u64,
                naming_scheme: "V2".into(), membership_id: membership, accepted_origin_catalog_revision: 1,
                exact_revision_scope_sha256: SCOPE.to_vec(),
            };
            let receipts = LancePartitionReadReceipts { closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],  manifest: Some(manifest_receipt),
                selected_membership_sha256: Some(membership_sha.clone()), complete_data_objects: complete.len() as u64,
                complete_membership_sha256: Some(complete_hash), objects,
                physical_projection: vec!["id".into(), field_name.into()] };
            (accepted, receipts, data, field, segment_uuid, details)
        });
        let closed = Arc::new(AtomicUsize::new(0));
        let mut metadata_owner = callbacks(&data[..1], &closed);
        let manifest_only = LancePartitionReadReceipts { closure_profile: 0, extent_root: None, extent_pack: None, member_proofs: vec![], extent_role_sha256: vec![],  manifest: receipts.manifest.clone(),
            selected_membership_sha256: Some(Checksum { algorithm: Algorithm::Sha256 as i32,
                digest: membership_digest(ROOT, &SCOPE, &[]).unwrap().to_vec() }),
            complete_data_objects: receipts.complete_data_objects,
            complete_membership_sha256: receipts.complete_membership_sha256.clone(),
            objects: Vec::new(), physical_projection: Vec::new() };
        let plan = LanceOfficialIndexReadPlanRequest { accepted_snapshot: Some(accepted.clone()), manifest_only: Some(manifest_only),
            field_id: Some(field), physical_projection: receipts.physical_projection.clone(), deadline_epoch_ms: now + 60_000,
            metadata_budget_bytes: METADATA_BUDGET, spec: Some(spec.clone()) }.encode_to_vec();
        let mut result = LanceCBuffer::empty();
        assert_eq!(unsafe { lance_ffi_plan_official_index_read(plan.as_ptr(), plan.len(), metadata_owner.as_mut_ptr(), &mut result) }, 0);
        assert!(metadata_owner[0].owner.is_null());
        assert_eq!(closed.load(Ordering::Relaxed), 1);
        let planned = LanceOfficialIndexReadPlanResult::decode(unsafe { std::slice::from_raw_parts(result.data, result.len) }).unwrap();
        unsafe { crate::ffi::storage::lance_ffi_buffer_free(result) };
        assert!(planned.sdk_joined);
        assert_eq!(planned.segment_uuid, segment_uuid);
        assert_eq!(planned.physical_rows, 512);
        assert_eq!(planned.index_details_sha256, details.to_vec());
        assert_eq!(planned.objects.iter().map(|object| object.relative_path.as_str()).collect::<Vec<_>>(),
            receipts.objects.iter().map(|object| object.relative_path.as_str()).collect::<Vec<_>>());
        let task = lance_ffi_selected_read_task_open(now + 60_000, 4096, METADATA_BUDGET, MAX_DECODED_BYTES as u64);
        assert!(!task.is_null());
        let request = LanceOfficialIndexReadSelection { accepted_snapshot: Some(accepted), field_id: Some(field), segment_uuid,
            query: Some(LanceOfficialIndexQuery { operation: Some(operation) }), physical_rows: planned.physical_rows,
            exact_read_receipts: Some(receipts), field_name: planned.field_name, spec: Some(spec),
            index_details_sha256: details.to_vec() }.encode_to_vec();
        let mut owners = callbacks(&data, &closed);
        let cursor = unsafe { lance_ffi_selected_official_index_open(task, request.as_ptr(), request.len(), owners.as_mut_ptr(), owners.len()) };
        assert!(!cursor.is_null());
        assert!(owners.iter().all(|slot| slot.owner.is_null()));
        let mut schema = FFI_ArrowSchema::empty();
        assert_eq!(unsafe { lance_ffi_selected_partition_schema(cursor, &mut schema) }, 0);
        let schema = Schema::try_from(&schema).unwrap();
        assert_eq!(schema.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(),
            vec!["id", field_name, score_name]);
        let mut retained = Vec::new();
        while let Some(batch) = output(cursor) { retained.push(batch); }
        unsafe { lance_ffi_selected_partition_close(cursor) };
        assert_eq!(unsafe { lance_ffi_selected_read_task_close(task) }, 0);
        assert_eq!(closed.load(Ordering::Relaxed), data.len() + 1);
        let mut actual = retained.iter().map(|batch| {
            assert_eq!(batch.num_columns(), 3);
            (batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0),
                batch.column(2).as_any().downcast_ref::<arrow_array::Float32Array>().unwrap().value(0))
        }).collect::<Vec<_>>();
        let mut expected = inventory[oracle].as_array().unwrap().iter().map(|row|
            (row["id"].as_i64().unwrap(), row["score"].as_f64().unwrap() as f32)).collect::<Vec<_>>();
        assert_eq!(actual.len(), expected.len());
        if number == 1 {
            assert!(actual.windows(2).all(|pair| pair[0].1 >= pair[1].1));
            actual.sort_by_key(|entry| entry.0);
            expected.sort_by_key(|entry| entry.0);
        }
        for (actual, expected) in actual.iter().zip(&expected) {
            assert_eq!(actual.0, expected.0);
            assert!((actual.1-expected.1).abs() <= 1.0e-5*expected.1.abs().max(1.0));
        }
    }
}

#[cfg(not(feature = "native-owner-fixtures"))]
pub(crate) fn actual_host_oss_selected_partition_reads_original_sdk_values() {
    const OSS_ROOT: &str = "oss://bucket/warehouse/table.lance";
    let (bytes, data, _) = actual_fixture();
    let mut partition = ScanPartitionDetail::decode(bytes.as_slice()).unwrap();
    let source = partition.accepted_snapshot.as_mut().unwrap();
    source.dataset_uri = OSS_ROOT.into();
    let receipts = partition.exact_read_receipts.as_mut().unwrap();
    // Change only outer provider metadata. The immutable manifest, data carrier,
    // deletion vector and survivor oracle remain the actual official SDK bytes.
    for object in receipts.manifest.iter_mut().chain(&mut receipts.objects) {
        object.revision.as_mut().unwrap().provider = Provider::Oss as i32;
    }
    let digest = Checksum {
        algorithm: Algorithm::Sha256 as i32,
        digest: membership_digest(OSS_ROOT, &SCOPE, &receipts.objects).unwrap().to_vec(),
    };
    receipts.selected_membership_sha256 = Some(digest.clone());
    receipts.complete_membership_sha256 = Some(digest);
    let bytes = partition.encode_to_vec();

    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    let task = lance_ffi_selected_read_task_open(now + 60_000, 1_048_576, METADATA_BUDGET,
        MAX_DECODED_BYTES as u64);
    assert!(!task.is_null());
    let closed = Arc::new(AtomicUsize::new(0));
    let mut owners = callbacks(&data, &closed);
    let wrong_provider = unsafe { lance_ffi_selected_partition_open(task, bytes.as_ptr(),
        bytes.len(), owners.as_mut_ptr(), owners.len()) };
    assert!(wrong_provider.is_null());
    assert!(owners.iter().all(|slot| !slot.owner.is_null()));

    let cursor = unsafe { lance_ffi_selected_oss_partition_open(task, bytes.as_ptr(),
        bytes.len(), owners.as_mut_ptr(), owners.len()) };
    assert!(!cursor.is_null(), "Official selected OSS partition must open");
    assert!(owners.iter().all(|slot| slot.owner.is_null() && slot.close.is_none()));
    for (value, position) in [(i64::MIN, 0_i64), (i64::MAX, 2_i64)] {
        let batch = output(cursor).unwrap();
        assert_eq!(batch.num_rows(), 1);
        let id = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let row = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((id.value(0), row.value(0)), (value, position));
    }
    assert!(output(cursor).is_none());
    unsafe { lance_ffi_selected_partition_close(cursor); }
    assert_eq!(unsafe { lance_ffi_selected_read_task_close(task) }, 0);
    assert_eq!(closed.load(Ordering::Relaxed), data.len());
}

pub(crate) fn actual_host_selected_partition_reads_original_values_and_retains_arrow_after_close() {
    let (partition, data, original_schema) = actual_fixture();
    if let Some(directory) = std::env::var_os("PANGROVA_LANCE_MANAGED_ABI_FIXTURE_ROOT") {
        let directory = PathBuf::from(directory).join("selected");
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join("partition.pb"), &partition).unwrap();
        fs::write(directory.join("member-count.txt"), format!("{}\n", data.len())).unwrap();
        for (index, bytes) in data.iter().enumerate() {
            fs::write(directory.join(format!("member-{index}.bin")), bytes.as_ref()).unwrap();
        }
    }

    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
    assert_eq!(crate::ffi::reader::lance_ffi_abi_version(), 49);
    let task = lance_ffi_selected_read_task_open(now + 60_000, 1_048_576, METADATA_BUDGET,
        MAX_DECODED_BYTES as u64);
    assert!(!task.is_null());
    #[cfg(not(feature = "native-owner-fixtures"))]
    let closed = Arc::new(AtomicUsize::new(0));
    #[cfg(feature = "native-owner-fixtures")]
    let mut native = native_host::Task::create(&partition, &data, now + 60_000);
    let open = || {
        #[cfg(not(feature = "native-owner-fixtures"))]
        let mut owners = callbacks(&data, &closed);
        #[cfg(feature = "native-owner-fixtures")]
        let mut owners = native.callbacks();
        #[cfg(feature = "native-owner-fixtures")]
        native.require_active();
        let cursor = unsafe { lance_ffi_selected_partition_open(task, partition.as_ptr(), partition.len(),
            owners.as_mut_ptr(), owners.len()) };
        assert!(!cursor.is_null(), "Official selected partition must open");
        #[cfg(feature = "native-owner-fixtures")]
        native.require_active();
        assert!(owners.iter().all(|slot| slot.owner.is_null() && slot.close.is_none()));
        cursor
    };
    let first = open();
    let second = open();
    let mut schema = FFI_ArrowSchema::empty();
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    assert_eq!(unsafe { lance_ffi_selected_partition_schema(first, &mut schema) }, 0);
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    assert_eq!(Schema::try_from(&schema).unwrap(), original_schema);
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    let retained = output(first).unwrap();
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    unsafe { lance_ffi_selected_partition_close(first); }
    #[cfg(not(feature = "native-owner-fixtures"))]
    assert_eq!(closed.load(Ordering::Relaxed), data.len());
    #[cfg(feature = "native-owner-fixtures")]
    {
        let facts = native.facts();
        assert_eq!(facts.closed, data.len() as u64);
        assert_eq!(facts.stopped, 0);
        assert_eq!(facts.active, 0);
    }
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    let first_row = output(second).unwrap();
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    assert_eq!(retained, first_row);
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    let second_row = output(second).unwrap();
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
    assert!(output(second).is_none());
    #[cfg(feature = "native-owner-fixtures")]
    native.require_active();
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
    #[cfg(not(feature = "native-owner-fixtures"))]
    assert_eq!(closed.load(Ordering::Relaxed), data.len() * 2);
    #[cfg(feature = "native-owner-fixtures")]
    {
        let facts = native.facts();
        assert_eq!(facts.closed, data.len() as u64 * 2);
        assert_eq!(facts.active, 0);
        assert_eq!(facts.stopped, 0);
        assert!(facts.payload_calls > 0 && facts.metadata_calls > 0);
        assert!(facts.requested_bytes > 0);
        assert_eq!(facts.requested_bytes, facts.returned_bytes);
        // Explicit host retirement only after the actual SDK task and both
        // cursor owners have been joined/released.
        native.finish();
    }
    assert_eq!(value(&retained, 0), i64::MIN);

    // The positive ordinary SDK fixture now also exercises the real C++
    // selected reader used by LanceBatchReader, with one SDK task owner for
    // two independently closed cursors. The default ABI fixture above stays
    // unchanged; this additional joined-owner path must not be claimed as
    // a whole Velox/Flight or physical cloud deployment test.
    #[cfg(feature = "native-owner-fixtures")]
    {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        let mut native = native_host::Task::create(&partition, &data, now + 60_000);
        let mut first = native.selected_reader(1_048_576, METADATA_BUDGET, MAX_DECODED_BYTES as u64);
        let mut second = native.selected_reader(1_048_576, METADATA_BUDGET, MAX_DECODED_BYTES as u64);
        assert_eq!(Schema::try_from(&first.schema()).unwrap(), original_schema);
        let held = first.next().unwrap();
        drop(first);
        assert_eq!(native.facts().closed, data.len() as u64);
        native.require_active();
        let left = second.next().unwrap();
        let right = second.next().unwrap();
        assert!(second.next().is_none());
        assert_eq!(held, left);
        assert_eq!([value(&left, 0), value(&right, 0)], [i64::MIN, i64::MAX]);
        assert_eq!([value(&left, 1), value(&right, 1)], [0, 2]);
        drop(second);
        let facts = native.facts();
        assert_eq!(facts.closed, (data.len() * 2) as u64);
        assert_eq!(facts.active, 0);
        assert_eq!(facts.stopped, 0);
        assert!(facts.metadata_calls > 0 && facts.payload_calls > 0);
        assert_eq!(facts.requested_bytes, facts.returned_bytes);
        native.finish();
        assert_eq!(value(&held, 0), i64::MIN);
    }
}
