//! Measure the real SDK's original DATA ranges, including metadata and read-ahead.
use super::*;
use arrow_array::{ffi as arrow_ffi, Array, BinaryArray, Int32Array, Int64Array, RecordBatchIterator, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema};
use crate::storage::joined_owner::{JoinedExactOwner, JoinedObjectStat, JoinedReadSource};
use lance::{dataset::WriteParams, Dataset};
use lance_file::version::LanceFileVersion;
use lance_io::object_store::ObjectStore as LanceStore;
use lance_table::io::commit::write_manifest_file_to_path;
use std::{fs, sync::atomic::{AtomicUsize, Ordering}, time::{SystemTime, UNIX_EPOCH}};

#[derive(Debug)]
struct Original {
    bytes: Vec<u8>,
    read: AtomicUsize,
}

#[async_trait::async_trait]
impl JoinedExactOwner for Original {
    async fn stat(&self) -> object_store::Result<JoinedObjectStat> {
        Ok(JoinedObjectStat { version: "original".into(), size: self.bytes.len() as u64,
            last_modified_epoch_seconds: 1_700_000_000, etag: None })
    }

    async fn read_at(&self, offset: u64, mut destination: Vec<u8>) -> object_store::Result<Vec<u8>> {
        let end = offset as usize + destination.len();
        destination.copy_from_slice(&self.bytes[offset as usize..end]);
        self.read.fetch_add(destination.len(), Ordering::Relaxed);
        Ok(destination)
    }
}

impl Original {
    fn new(bytes: Vec<u8>) -> Arc<Self> {
        Arc::new(Self { bytes, read: AtomicUsize::new(0) })
    }

    async fn exact(self: &Arc<Self>, task: &Arc<JoinedReadTask>, path: Path) -> ExactObject {
        let source = JoinedReadSource::new(task.clone(), self.clone(), path, "original".into(),
            self.bytes.len() as u64).unwrap();
        ExactObject::from_joined(source, JOINED_RANGE_BYTES).await.unwrap()
    }
}

struct Fixture(std::path::PathBuf);
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn struct_children_prune_real_carrier_bytes_and_preserve_nulls_and_original_order() {
    exercise(LanceFileVersion::V2_0, false);
    exercise(LanceFileVersion::V2_2, true);
}

fn exercise(version: LanceFileVersion, nullable_parent: bool) {
    let directory = Fixture(std::env::temp_dir().join(format!("pangrova-struct-{}", uuid::Uuid::new_v4())));
    fs::create_dir(&directory.0).unwrap();
    let task = Arc::new(JoinedReadTask::default());
    let runtime = runtime().unwrap();
    let (mut narrow, mut full, data) = runtime.block_on(async {
        let wide: Vec<u8> = (0..32_768u32).flat_map(|i| Sha256::digest(i.to_le_bytes())).collect();
        let fields: Fields = vec![Field::new("wide", DataType::Binary, true),
            Field::new("score", DataType::Int32, true)].into();
        let payload = StructArray::new(fields, vec![
            Arc::new(BinaryArray::from(vec![Some(wide.as_slice()), None, None])),
            Arc::new(Int32Array::from_iter([Some(81), None, None])),
        ], nullable_parent.then(|| NullBuffer::from(vec![true, false, true])));
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![10, 11, 12])) as arrow_array::ArrayRef),
            ("payload", Arc::new(payload) as arrow_array::ArrayRef),
        ]).unwrap();
        let schema = batch.schema();
        let ds = Dataset::write(RecordBatchIterator::new([Ok(batch)], schema),
            directory.0.to_str().unwrap(), Some(WriteParams { enable_stable_row_ids: true,
                data_storage_version: Some(version), ..Default::default() })).await.unwrap();
        let mut manifest = ds.manifest().clone();
        let membership = "e".repeat(64);
        manifest.tag = Some(membership.clone());
        let schema_sha256 = crate::read::physical_file::legacy_digest(&Schema::from(&manifest.schema)).unwrap();
        let root = Path::parse("warehouse/table.lance").unwrap();
        let path = root.clone().join("_pangrova").join("prepared").join(format!("{membership}.manifest"));
        let store = LanceStore::memory();
        write_manifest_file_to_path(&store, &mut manifest, None, &path, None).await.unwrap();
        let bytes = Original::new(store.read_one_all(&path).await.unwrap().to_vec());
        let fragment = &manifest.fragments[0];
        let file = &fragment.files[0];
        let data = Original::new(fs::read(directory.0.join("data").join(&file.path)).unwrap());
        let data_path = root.clone().join("data").join(file.path.as_str());
        let open = || async {
            let mut reader = SnapshotReadSession::open_projection(SnapshotReadInput {
                membership: ReadMembership::CatalogV1 { id: membership.clone(), schema_sha256 },
                version: manifest.version, manifest_sha256: Sha256::digest(&bytes.bytes).into(),
                manifest: bytes.exact(&task, path.clone()).await, dataset_root: root.clone(),
                bases: HashMap::new(), objects: HashMap::new(),
            }, Some(&task), true, 1024, METADATA_BUDGET, MAX_DECODED_BYTES, fragment.id, 3).await.unwrap();
            reader.set_projection(&["payload", "id"]).unwrap();
            let required = reader.required_objects().unwrap();
            assert_eq!(required.len(), 1);
            assert_eq!(required[0].path, data_path);
            let exact = data.exact(&task, data_path.clone()).await;
            let joined = reader.hydrate_exact_selection(HashMap::from([((None, data_path.clone()), exact)]))
                .unwrap().with_joined_task(&task).unwrap();
            LanceCSelectedPartition { reader: SelectedReader::Partition(joined), task: task.clone(),
                runtime: runtime.clone(),
                deadline: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64 + 60_000 }
        };
        (open().await, open().await, data)
    });
    let project = |reader: &mut LanceCSelectedPartition, pairs: &[[u32; 2]]| unsafe {
        lance_ffi_selected_partition_project_struct_children(reader, pairs.as_ptr(), pairs.len())
    };
    for invalid in [vec![], vec![[0, 2]], vec![[2, 0]], vec![[1, 0]], vec![[0, 1], [0, 1]],
        vec![[0, 1], [0, 0]], vec![[0, 0], [0, 1]], vec![[0, 0]; MAX_FIELDS + 1]] {
        assert_eq!(project(&mut narrow, &invalid), -1);
    }
    assert_eq!(project(&mut narrow, &[[0, 1]]), 0);
    assert_eq!(project(&mut narrow, &[[0, 0]]), -1);
    assert_eq!(data.read.load(Ordering::Relaxed), 0);
    let fetch = |reader: &mut LanceCSelectedPartition| {
        let mut array = FFI_ArrowArray::empty();
        let mut schema = FFI_ArrowSchema::empty();
        assert_eq!(unsafe { lance_ffi_selected_partition_next(reader, 3, &mut array, &mut schema) }, 1);
        let batch = RecordBatch::from(StructArray::from(unsafe { arrow_ffi::from_ffi(array, &schema) }.unwrap()));
        assert_eq!(project(reader, &[[0, 1]]), -1);
        assert_eq!(batch.schema().field(0).name(), "payload");
        assert_eq!(batch.schema().field(1).name(), "id");
        assert_eq!(batch.num_rows(), 3);
        batch
    };
    let projected = fetch(&mut narrow);
    let narrow_bytes = data.read.swap(0, Ordering::Relaxed);
    let original = fetch(&mut full);
    let full_bytes = data.read.load(Ordering::Relaxed);
    eprintln!("Original DATA bytes {version:?} full={full_bytes} projected={narrow_bytes}");
    assert!(narrow_bytes > 0 && narrow_bytes + 512 * 1024 < full_bytes);
    assert_eq!(projected.column(1), original.column(1));
    let selected = projected.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    let all = original.column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(selected.num_columns(), 1);
    assert_eq!(selected.column_names(), vec!["score"]);
    assert_eq!(selected.nulls(), all.nulls());
    assert_eq!(selected.is_null(1), nullable_parent);
    assert!(selected.is_valid(2));
    assert_eq!(selected.column(0), all.column(1));
    assert!(selected.column(0).is_null(2));
    assert_eq!(selected.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 81);
    drop((full, narrow));
    runtime.block_on(task.close()).unwrap();
}
