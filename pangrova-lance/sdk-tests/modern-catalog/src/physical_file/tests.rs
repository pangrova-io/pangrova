use super::*;
use arrow_array::{
    ffi, types::Float32Type, Array, FixedSizeListArray, Float32Array, Int64Array, StringArray,
    StructArray,
};
use arrow_schema::{DataType, Field};
use futures::TryStreamExt;
use object_store::{local::LocalFileSystem, memory::InMemory, ObjectStore, ObjectStoreExt};
use sha2::Digest;

use crate::table::control_metadata::observe;

const FILE_BOUND: usize = 64 * 1024 * 1024;

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn batch() -> RecordBatch {
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        [
            Some(vec![Some(1.0), Some(-2.0), Some(3.5)]),
            None,
            Some(vec![Some(0.0), Some(4.0), Some(-5.0)]),
        ],
        3,
    );
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("embedding", vectors.data_type().clone(), true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![i64::MIN, 7, i64::MAX])),
            Arc::new(StringArray::from(vec![Some("café"), None, Some("last")])),
            Arc::new(vectors),
        ],
    )
    .unwrap()
}

async fn receipt(store: Arc<dyn ObjectStore>, path: &Path) -> ExactObject {
    let meta = observe(store.as_ref(), path, None).await.unwrap();
    ExactObject::new(store, meta, FILE_BOUND).unwrap()
}

fn verify_content(batches: &[RecordBatch]) {
    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    assert_eq!(rows, 3);
    let ids = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, [i64::MIN, 7, i64::MAX]);
    let first = &batches[0];
    assert_eq!(
        first
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "café"
    );
    let vector = first
        .column(2)
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .unwrap()
        .value(0);
    assert_eq!(
        vector
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[1.0, -2.0, 3.5]
    );
    let nulls = batches
        .iter()
        .flat_map(|b| (0..b.num_rows()).map(|i| (b.column(1).is_null(i), b.column(2).is_null(i))))
        .collect::<Vec<_>>();
    assert_eq!(nulls, [(false, false), (true, true), (false, false)]);
}

#[test]
fn actual_modern_v2_0_writer_reader_preserve_old_wire_grammar_projection_and_c_data() {
    runtime().block_on(async {
        let stage = crate::write::physical_stage::FileStage::new(
            &std::env::temp_dir(), FILE_BOUND as u64,
        )
        .unwrap();
        let store = crate::storage::sdk::scoped_lance_store(Arc::new(
            stage.bounded_store(Arc::new(LocalFileSystem::new())),
        ));
        assert!(!store.has_direct_local_paths());
        let path = stage.object().clone();
        let expected = batch();
        let data = StructArray::from(expected.clone()).to_data();
        let (array, schema) = ffi::to_ffi(&data).unwrap();
        let imported = unsafe { ffi::from_ffi(array, &schema) }.unwrap();
        let imported = RecordBatch::from(StructArray::from(imported));
        assert_eq!(imported, expected);
        let summary = write_legacy(
            &store,
            &path,
            expected.schema().as_ref(),
            &[imported.slice(0, 1), imported.slice(1, 2)],
        )
        .await
        .unwrap();
        assert_eq!(stage.size().unwrap(), summary.size_bytes);
        assert_eq!(stage.version().unwrap(), (0, 3));
        let mut staged = vec![0; usize::try_from(summary.size_bytes).unwrap()];
        let staged_digest = stage.load(&mut staged).unwrap();
        assert_eq!(
            staged_digest,
            <[u8; 32]>::from(sha2::Sha256::digest(&staged))
        );
        assert!(stage.load(&mut staged[..1]).is_err());
        #[cfg(feature = "physical-fixtures")]
        {
            let fixture = std::path::PathBuf::from(
                std::env::var("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT").unwrap(),
            );
            // This tiny official writer output is exported unchanged for the
            // independent old SDK reader, not rewritten or converted.
            std::fs::write(fixture.join("modern-legacy.lance"), &staged).unwrap();
        }
        let object = receipt(store.inner.clone(), &path).await;
        assert_eq!(summary.num_rows, 3);
        assert_eq!(summary.size_bytes, object.size());
        let mut footer = object
            .stream_range(object.size() - 8..object.size(), 8)
            .await
            .unwrap();
        // Original Lance 0.20 V2.0 spelling is (0,3), no footer rewriting.
        assert_eq!(
            footer.try_next().await.unwrap().unwrap().as_ref(),
            &[0, 0, 3, 0, b'L', b'A', b'N', b'C']
        );
        let digest = legacy_digest(expected.schema().as_ref()).unwrap();
        let reader = open_exact_file(
            object.clone(),
            ConcreteFileVersion::V2_0,
            3,
            Some(digest),
            METADATA_BUDGET,
        )
        .await
        .unwrap();
        let values = read_projected(&reader, &["id", "label", "embedding"], 0..3, 2)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        verify_content(&values);
        let selected = read_projected(&reader, &["id"], 1..3, 1)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(selected.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        assert_eq!(selected.len(), 2);
        assert_eq!(
            selected[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            7
        );
        assert!(read_projected(&reader, &["id"], 2..4, 1).await.is_err());
        assert!(open_exact_file(
            object.clone(),
            ConcreteFileVersion::V2_0,
            3,
            Some(digest),
            1
        )
        .await
        .is_err());
        assert!(open_exact_file(
            object.clone(),
            ConcreteFileVersion::V2_0,
            4,
            Some(digest),
            METADATA_BUDGET
        )
        .await
        .is_err());
        assert!(open_exact_file(
            object,
            ConcreteFileVersion::V2_0,
            3,
            Some([0; 32]),
            METADATA_BUDGET
        )
        .await
        .is_err());
        drop(reader);
        stage.close().unwrap();
        assert!(stage.size().is_err());
    });
}

#[test]
fn actual_physical_versions_project_literal_media_field_names_in_requested_order() {
    runtime().block_on(async {
        let nested = StructArray::from(vec![(
            Arc::new(Field::new("frame", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![101, 102, 103])) as arrow_array::ArrayRef,
        )]);
        let expected = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef),
            ("media`label", Arc::new(StringArray::from(vec!["rgb", "depth", "sound"]))),
            ("payload,raw", Arc::new(StringArray::from(vec!["near", "far", "quiet"]))),
            ("sample", Arc::new(nested)),
        ]).unwrap();
        for version in [ConcreteFileVersion::V2_0, ConcreteFileVersion::V2_1] {
            let stage = crate::write::physical_stage::FileStage::new(
                &std::env::temp_dir(), FILE_BOUND as u64,
            ).unwrap();
            let store = crate::storage::sdk::scoped_lance_store(Arc::new(
                stage.bounded_store(Arc::new(LocalFileSystem::new())),
            ));
            let path = stage.object().clone();
            let mut writer = versions::create_writer(
                version,
                store.create(&path).await.unwrap(),
                Schema::try_from(expected.schema().as_ref()).unwrap(),
                FileWriterOptions {
                    data_cache_bytes: Some(IO_BUDGET),
                    max_page_bytes: Some(IO_BUDGET),
                    keep_original_array: Some(false),
                },
            ).unwrap();
            writer.write_batch(&expected).await.unwrap();
            let summary = writer.finish().await.unwrap();
            assert_eq!(summary.num_rows, 3);
            let reader = open_exact_file(
                receipt(store.inner.clone(), &path).await,
                version, 3,
                Some(legacy_digest(expected.schema().as_ref()).unwrap()),
                METADATA_BUDGET,
            ).await.unwrap();

            let projection = ["payload,raw", "sample", "media`label"];
            let batches = read_projected(&reader, &projection, 1..3, 1)
                .await.unwrap().try_collect::<Vec<_>>().await.unwrap();
            let expected = expected.project(&[2, 3, 1]).unwrap().slice(1, 2);
            assert_eq!(batches.len(), 2);
            for (index, batch) in batches.iter().enumerate() {
                assert_eq!(batch.num_rows(), 1);
                assert_eq!(batch.num_columns(), projection.len());
                for (ordinal, name) in projection.iter().enumerate() {
                    assert_eq!(batch.schema().field(ordinal).name().as_str(), *name);
                    assert_eq!(
                        batch.column(ordinal).to_data(),
                        expected.column(ordinal).slice(index, 1).to_data(),
                    );
                }
            }
            drop(reader);
            stage.close().unwrap();
        }
    });
}

#[cfg(feature = "snapshot-reader")]
#[test]
fn contiguous_accepted_offsets_preserve_official_physical_values_and_page_bounds() {
    runtime().block_on(async {
        let row_count = 4608_u32;
        let expected = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from_iter_values(0..i64::from(row_count))) as arrow_array::ArrayRef),
            ("label", Arc::new(StringArray::from_iter((0..row_count).map(|row| {
                (row % 13 != 0).then(|| format!("frame-{row}-λ"))
            })))),
            ("embedding", Arc::new(FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                (0..row_count).map(|row| (row % 37 != 0).then(|| {
                    vec![Some(row as f32 / 16.0), Some(-(row as f32) / 8.0), Some(0.25)]
                })), 3,
            ))),
        ]).unwrap();
        for version in [
            ConcreteFileVersion::V2_0, ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2,
        ] {
            let stage = crate::write::physical_stage::FileStage::new(
                &std::env::temp_dir(), FILE_BOUND as u64,
            ).unwrap();
            let store = crate::storage::sdk::scoped_lance_store(Arc::new(
                stage.bounded_store(Arc::new(LocalFileSystem::new())),
            ));
            let path = stage.object().clone();
            let mut writer = versions::create_writer(
                version,
                store.create(&path).await.unwrap(),
                Schema::try_from(expected.schema().as_ref()).unwrap(),
                FileWriterOptions {
                    data_cache_bytes: Some(IO_BUDGET),
                    max_page_bytes: Some(64 * 1024),
                    keep_original_array: Some(false),
                },
            ).unwrap();
            writer.write_batch(&expected).await.unwrap();
            let summary = writer.finish().await.unwrap();
            assert_eq!(summary.num_rows, u64::from(row_count));
            let reader = open_exact_file(
                receipt(store.inner.clone(), &path).await,
                version, u64::from(row_count), None, METADATA_BUDGET,
            ).await.unwrap();
            // Cross a real SDK decoder page, a non-zero start, a bounded
            // 4096-row page, the final row, and an ordinary scattered cohort.
            for offsets in [
                vec![0], (33..1057).collect(), (511..4607).collect(),
                vec![row_count - 1], vec![1, 13, 1024, 1027, 4096, row_count - 1],
            ] {
                let original = reader.read_stream(
                    ReadBatchParams::Indices(arrow_array::UInt32Array::from(offsets.clone())),
                    1024, 1, FilterExpression::no_filter(),
                ).await.unwrap();
                let oracle_schema = original.schema();
                let oracle = original.try_collect::<Vec<_>>().await.unwrap();
                let (schema, current) = read_accepted_indices(&reader, &offsets).await.unwrap();
                let current = current.try_collect::<Vec<_>>().await.unwrap();
                assert_eq!(schema, oracle_schema);
                assert!(current.iter().all(|batch| batch.num_rows() > 0 && batch.num_rows() <= 1024));
                assert_eq!(current.iter().map(RecordBatch::num_rows).sum::<usize>(), offsets.len());
                let actual = arrow_select::concat::concat_batches(&schema, &current).unwrap();
                let prior = arrow_select::concat::concat_batches(&schema, &oracle).unwrap();
                assert_eq!(actual, prior);
                let ids = actual.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(ids.values().as_ref(), offsets.iter().map(|row| i64::from(*row)).collect::<Vec<_>>());
            }
            drop(reader);
            stage.close().unwrap();
        }
    });
}

#[test]
fn modern_writer_abort_does_not_publish_fixture_object() {
    runtime().block_on(async {
        let stage = crate::write::physical_stage::FileStage::new(
            &std::env::temp_dir(), FILE_BOUND as u64,
        )
        .unwrap();
        let store = crate::storage::sdk::scoped_lance_store(Arc::new(
            stage.bounded_store(Arc::new(LocalFileSystem::new())),
        ));
        let path = stage.object().clone();
        let input = batch();
        let schema = Schema::try_from(input.schema().as_ref()).unwrap();
        let mut writer = versions::create_writer(
            ConcreteFileVersion::V2_0,
            store.create(&path).await.unwrap(),
            schema,
            FileWriterOptions {
                keep_original_array: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
        writer.write_batch(&input).await.unwrap();
        writer.abort().await;
        assert!(store.inner.head(&path).await.is_err());
        stage.close().unwrap();
    });
}

#[test]
fn physical_stage_single_owner_and_byte_grant_applies_across_sdk_wrappers() {
    runtime().block_on(async {
        let stage = crate::write::physical_stage::FileStage::new(&std::env::temp_dir(), 64).unwrap();
        let physical = Arc::new(LocalFileSystem::new());
        let first = stage.bounded_store(physical.clone());
        let second = stage.bounded_store(physical.clone());
        let path = stage.object();
        assert!(first.put(path, vec![0; 65].into()).await.is_err());
        assert!(physical.head(path).await.is_err());
        assert!(second.put(path, vec![0; 48].into()).await.is_err());
        assert!(physical.head(path).await.is_err());
        stage.close().unwrap();
    });
}

#[test]
fn exact_data_chunks_reject_replacement_and_never_allocate_whole_object() {
    runtime().block_on(async {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let path = Path::from("owned/payload");
        store.put(&path, "abcdefgh".into()).await.unwrap();
        let exact = receipt(store.clone(), &path).await;
        let mut chunks = exact.stream_range(0..8, 3).await.unwrap();
        assert_eq!(chunks.try_next().await.unwrap().unwrap().as_ref(), b"abc");
        store.put(&path, "ABCDEFGH".into()).await.unwrap();
        assert!(chunks.try_next().await.is_err());
        assert!(exact.stream_range(0..0, 3).await.is_err());

        let file =
            std::env::temp_dir().join(format!("pangrova-exact-range-{}", uuid::Uuid::new_v4()));
        use std::io::{Seek, SeekFrom, Write};
        let mut output = std::fs::File::create(&file).unwrap();
        let offset = (5_u64 << 30) + 17;
        output.seek(SeekFrom::Start(offset)).unwrap();
        output.write_all(b"sparse-tail").unwrap();
        drop(output);
        let path = Path::from_absolute_path(&file).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let exact = receipt(store, &path).await;
        assert_eq!(exact.size(), offset + 11);
        let chunks = exact
            .stream_range(offset..offset + 11, 4)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(chunks.iter().all(|chunk| chunk.len() <= 4));
        assert_eq!(chunks.concat(), b"sparse-tail");
        std::fs::remove_file(file).unwrap();
    });
}

#[cfg(feature = "physical-fixtures")]
#[test]
fn actual_lance_0_20_written_v2_0_file_opens_without_footer_rewrite() {
    runtime().block_on(async {
        let root = std::path::PathBuf::from(
            std::env::var("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT")
                .expect("Generate official legacy and modern fixtures with physical_fixtures.py"),
        );
        let path = Path::from_absolute_path(root.join("legacy.lance")).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
        let object = receipt(store, &path).await;
        let digest = legacy_digest(batch().schema().as_ref()).unwrap();
        let reader = open_exact_file(
            object,
            ConcreteFileVersion::V2_0,
            3,
            Some(digest),
            METADATA_BUDGET,
        )
        .await
        .unwrap();
        let batches = read_projected(&reader, &["id", "label", "embedding"], 0..3, 2)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        verify_content(&batches);
    });
}

#[cfg(all(feature = "physical-fixtures", feature = "native-read-abi"))]
#[test]
fn ordinary_historical_physical_file_uses_existing_bounded_c_data_reader_abi() {
    use crate::{
        canonical::pangrova::protocol::v2::{
            file_split_detail::ReadUnit, CatalogExecutionBinding, FileFormat, FileSplitDetail,
            ObjectStoreExecutionBinding, PhysicalFileScanDetail,
        },
        ffi::ordinary_reader::*,
        ffi::storage::{lance_ffi_storage_close, lance_ffi_storage_open},
    };
    use prost::Message;
    use std::ffi::CString;
    use arrow_schema::ffi::FFI_ArrowSchema;

    // The original physical-file corpus is generated by official Lance 0.20.
    // This ordinary immutable scan does not construct a retained receipt.
    let root = std::path::PathBuf::from(
        std::env::var("PANGROVA_LANCE_PHYSICAL_FIXTURE_ROOT").unwrap());
    let file = root.join("legacy.lance");
    let binding = ObjectStoreExecutionBinding {
        catalog: Some(CatalogExecutionBinding {
            catalog_name: "lake".into(), connector_provider: "paimon".into(),
            catalog_incarnation_id: "fixture".into(), catalog_revision: 1, ..Default::default()
        }),
        tenant_id: "fixture-tenant".into(),
        warehouse_uri: root.to_str().unwrap().into(),
        ..Default::default()
    }.encode_to_vec();
    let detail = FileSplitDetail {
        file_format: FileFormat::Lance as i32,
        read_unit: Some(ReadUnit::PhysicalFileScan(PhysicalFileScanDetail {
            physical_rows: 3, row_start: 1, row_end: 3, ..Default::default()
        })),
        ..Default::default()
    }.encode_to_vec();
    let storage = unsafe { lance_ffi_storage_open(binding.as_ptr(), binding.len()) };
    assert!(!storage.is_null());
    let uri = CString::new(file.to_str().unwrap()).unwrap();
    let size = std::fs::metadata(&file).unwrap().len();
    let reader = unsafe {
        lance_ffi_reader_open(storage, uri.as_ptr(), 1, detail.as_ptr(), detail.len(), size)
    };
    assert!(!reader.is_null());
    unsafe { lance_ffi_storage_close(storage); }
    let mut full = FFI_ArrowSchema::empty();
    assert_eq!(unsafe { lance_ffi_reader_schema(reader, &mut full) }, 0);
    assert_eq!(ArrowSchema::try_from(&full).unwrap().fields(), batch().schema().fields());
    let col1 = CString::new("id").unwrap();
    let col2 = CString::new("label").unwrap();
    let columns = [col1.as_ptr(), col2.as_ptr()];
    assert_eq!(unsafe { lance_ffi_reader_set_projection(reader, columns.as_ptr(), 2) }, 0);
    let mut outputs = Vec::new();
    for (requested, expected_position) in [(1, 1), (64, 2)] {
        let mut array = ffi::FFI_ArrowArray::empty();
        let mut schema = FFI_ArrowSchema::empty();
        assert_eq!(unsafe { lance_ffi_reader_next(reader, &mut array, &mut schema, requested) }, 1);
        let mut position = 0;
        assert_eq!(unsafe { lance_ffi_reader_last_batch_row_start(reader, &mut position) }, 0);
        assert_eq!(position, expected_position);
        outputs.push((array, schema));
    }
    let mut end_array = ffi::FFI_ArrowArray::empty();
    let mut end_schema = FFI_ArrowSchema::empty();
    assert_eq!(unsafe { lance_ffi_reader_next(reader, &mut end_array, &mut end_schema, 64) }, 0);
    unsafe { lance_ffi_reader_close(reader); }
    // Both C Data exports survive the opaque reader/runtime owner.
    let values: Vec<_> = outputs.into_iter().map(|(array, schema)|
        RecordBatch::from(StructArray::from(unsafe { ffi::from_ffi(array, &schema) }.unwrap()))
    ).collect();
    assert_eq!(values[0].num_columns(), 2);
    assert_eq!(values[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 7);
    assert_eq!(values[1].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), i64::MAX);
    assert!(values[0].column(1).is_null(0));
    assert_eq!(values[1].column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), "last");
}
