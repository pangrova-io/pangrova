use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{Int64Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::{
    Array, Float64Array, Int64Array, LargeBinaryArray, ListArray, RecordBatch, RecordBatchIterator,
    StringArray, StructArray,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use lance::dataset::WriteParams;
use lance::{Dataset, Error};
use lance_core::datatypes::{
    Schema as LanceSchema, BLOB_META_KEY, LANCE_STORAGE_CLASS_SCHEMA_META_KEY,
};
use lance_encoding::version::LanceFileVersion;
use lance_file::format::{MAGIC, MAJOR_VERSION, MINOR_VERSION};
use lance_file::v2::writer::{FileWriter, FileWriterOptions};
use lance_io::object_store::ObjectStore;
use lance_io::traits::WriteExt;
use lance_table::feature_flags::{FLAG_MOVE_STABLE_ROW_IDS, FLAG_UNKNOWN};
use lance_table::format::{DataStorageFormat, Manifest};
use lance_table::io::commit::ManifestNamingScheme;
use lance_table::io::manifest::write_manifest;
use object_store::path::Path;

use crate::preparation::managed_data_objects;

struct TempDataset {
    directory: std::path::PathBuf,
    uri: String,
}

impl TempDataset {
    fn new(label: &str) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "pangrova-lance-compat-{label}-{}",
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir(&directory).unwrap();
        let uri = directory.to_str().unwrap().to_owned();
        Self { directory, uri }
    }
}

impl Drop for TempDataset {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.directory).unwrap();
    }
}

async fn write_dataset(
    uri: &str,
    batch: RecordBatch,
    version: LanceFileVersion,
    stable_row_ids: bool,
) -> Dataset {
    let reader = RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema());
    Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            data_storage_version: Some(version),
            enable_move_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

fn simple_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap()
}

fn nested_batch() -> RecordBatch {
    let mut tags = ListBuilder::new(StringBuilder::new());
    tags.values().append_value("alpha");
    tags.values().append_value("beta");
    tags.append(true);
    tags.append(false);
    tags.values().append_value("gamma");
    tags.append(true);
    let tags = tags.finish();

    let profile = StructArray::try_new(
        Fields::from(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
        ]),
        vec![
            Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
            Arc::new(Float64Array::from(vec![Some(1.5), None, Some(3.5)])),
        ],
        None,
    )
    .unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tags", tags.data_type().clone(), true),
        Field::new("profile", profile.data_type().clone(), true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(tags),
            Arc::new(profile),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn legacy_and_v2_nested_datasets_round_trip_through_the_sdk() {
    for version in [LanceFileVersion::Legacy, LanceFileVersion::V2_0] {
        let fixture = TempDataset::new(&version.to_string());
        let expected = nested_batch();
        let dataset = write_dataset(&fixture.uri, expected.clone(), version, false).await;
        assert!(managed_data_objects(dataset.manifest()).is_ok());

        let actual = dataset.scan().try_into_batch().await.unwrap();
        assert_eq!(actual.num_rows(), expected.num_rows());
        assert_eq!(actual.column(0).as_ref(), expected.column(0).as_ref());
        let actual_profile = actual
            .column(2)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let expected_profile = expected
            .column(2)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(
            actual_profile.column(0).as_ref(),
            expected_profile.column(0).as_ref()
        );
        let actual_scores = actual_profile
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let expected_scores = expected_profile
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        if version == LanceFileVersion::Legacy {
            assert_eq!(actual_scores.value(1), 0.0);
        } else {
            assert_eq!(actual_scores, expected_scores);
        }
        let actual_tags = actual
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let expected_tags = expected
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            actual_tags.value(0).as_ref(),
            expected_tags.value(0).as_ref()
        );
        assert_eq!(
            actual_tags.value(2).as_ref(),
            expected_tags.value(2).as_ref()
        );
        if version == LanceFileVersion::Legacy {
            assert!(!actual_tags.is_null(1));
            assert_eq!(actual_tags.value(1).len(), 0);
        } else {
            assert!(actual_tags.is_null(1));
        }
    }
}

#[tokio::test]
async fn v2_1_scalar_dataset_round_trips_through_the_sdk() {
    let fixture = TempDataset::new("v2-1-scalar");
    let expected = simple_batch();
    let dataset = write_dataset(
        &fixture.uri,
        expected.clone(),
        LanceFileVersion::V2_1,
        false,
    )
    .await;
    assert!(managed_data_objects(dataset.manifest()).is_ok());
    let actual = dataset.scan().try_into_batch().await.unwrap();
    assert_eq!(actual.column(0).as_ref(), expected.column(0).as_ref());
}

#[tokio::test]
async fn arrow_map_is_rejected_by_the_pinned_sdk_schema_contract() {
    let fixture = TempDataset::new("map");
    let mut attributes = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    attributes.keys().append_value("x");
    attributes.values().append_value(10);
    attributes.append(true).unwrap();
    let attributes = attributes.finish();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "attributes",
        attributes.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(attributes)]).unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let error = Dataset::write(
        reader,
        &fixture.uri,
        Some(WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_1),
            ..Default::default()
        }),
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("Unsupported data type: Map"),
        "{error}"
    );
}

#[tokio::test]
async fn stable_row_ids_and_deletion_files_are_rejected_by_managed_publication() {
    for version in [LanceFileVersion::V2_0, LanceFileVersion::V2_1] {
        let fixture = TempDataset::new(&format!("row-ids-{version}"));
        let mut dataset = write_dataset(&fixture.uri, simple_batch(), version, true).await;
        assert_ne!(
            dataset.manifest().reader_feature_flags & FLAG_MOVE_STABLE_ROW_IDS,
            0
        );
        let error = managed_data_objects(dataset.manifest()).unwrap_err();
        assert!(error.contains("row-id"), "{error}");

        dataset.delete("id = 1").await.unwrap();
        let error = managed_data_objects(dataset.manifest()).unwrap_err();
        assert!(error.contains("deletion"), "{error}");
    }
}

#[tokio::test]
async fn legacy_blob_marked_v2_file_is_accepted_and_manifest_is_rejected_by_managed_publication() {
    let fixture = TempDataset::new("legacy-blob-v2-file");
    let large = vec![0x5a_u8; 2 * 1024 * 1024];
    let blob_field =
        Field::new("payload", DataType::LargeBinary, true).with_metadata(HashMap::from([
            (BLOB_META_KEY.to_owned(), "true".to_owned()),
            (
                LANCE_STORAGE_CLASS_SCHEMA_META_KEY.to_owned(),
                "blob".to_owned(),
            ),
        ]));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        blob_field,
    ]));
    let small: &[u8] = b"small";
    let payloads = LargeBinaryArray::from(vec![Some(small), None, Some(large.as_slice())]);
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(payloads),
        ],
    )
    .unwrap();
    let store = ObjectStore::local();
    let object = Path::from_absolute_path(fixture.directory.join("blob.lance")).unwrap();
    let mut writer = FileWriter::new_lazy(
        store.create(&object).await.unwrap(),
        FileWriterOptions {
            format_version: Some(LanceFileVersion::V2_0),
            ..Default::default()
        },
    );
    writer.write_batch(&batch).await.unwrap();
    assert_eq!(writer.finish().await.unwrap(), 3);

    let schema = LanceSchema::try_from(batch.schema().as_ref()).unwrap();
    let manifest = Manifest::new(
        schema,
        Arc::new(vec![]),
        DataStorageFormat::new(LanceFileVersion::V2_0),
        Some(1),
    );
    let error = managed_data_objects(&manifest).unwrap_err();
    assert!(error.contains("blob"), "{error}");
}

#[test]
fn modern_blob_semantics_cannot_be_admitted_by_legacy_schema_fingerprint_or_membership() {
    use arrow::ffi::FFI_ArrowSchema;
    let logical = DataType::Struct(Fields::from(vec![
        Field::new("data", DataType::LargeBinary, true),
        Field::new("uri", DataType::Utf8, true),
        Field::new("position", DataType::UInt64, true),
        Field::new("size", DataType::UInt64, true),
    ]));
    let ordinary = Field::new("payload", logical, true);
    let modern = ordinary.clone().with_metadata(HashMap::from([(
        "ARROW:extension:name".to_owned(),
        "lance.blob.v2".to_owned(),
    )]));
    let plain_schema = Schema::new(vec![ordinary]);
    let modern_schema = Schema::new(vec![modern]);

    // Existing ordinary SHA identity is unchanged; modern semantic metadata must never
    // be accepted through the metadata-free compatibility hash.
    let ffi_plain = FFI_ArrowSchema::try_from(&plain_schema).unwrap();
    let mut actual = [0u8; 32];
    assert_eq!(
        crate::lance_ffi_schema_fingerprint(&ffi_plain, actual.as_mut_ptr(), actual.len()),
        0
    );
    assert_eq!(actual, crate::canonical_schema_fingerprint(&plain_schema));
    let ffi_modern = FFI_ArrowSchema::try_from(&modern_schema).unwrap();
    let mut sentinel = [0xa5u8; 32];
    assert_eq!(
        crate::lance_ffi_schema_fingerprint(&ffi_modern, sentinel.as_mut_ptr(), sentinel.len()),
        -1
    );
    assert_eq!(sentinel, [0xa5; 32]);

    let sdk_schema = LanceSchema::try_from(&modern_schema).unwrap();
    let manifest = Manifest::new(
        sdk_schema,
        Arc::new(vec![]),
        DataStorageFormat::new(LanceFileVersion::V2_0),
        None,
    );
    let error = managed_data_objects(&manifest).unwrap_err();
    assert!(error.contains("blob v2"), "{error}");
}

#[tokio::test]
async fn unknown_reader_feature_flags_are_rejected_before_dataset_open() {
    let fixture = TempDataset::new("unknown-flag");
    let arrow_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let schema = LanceSchema::try_from(arrow_schema.as_ref()).unwrap();
    let mut manifest = Manifest::new(
        schema,
        Arc::new(vec![]),
        DataStorageFormat::new(LanceFileVersion::V2_0),
        None,
    );
    manifest.version = 1;
    manifest.reader_feature_flags = FLAG_UNKNOWN;
    manifest.writer_feature_flags = FLAG_UNKNOWN;

    let store = ObjectStore::local();
    let base = Path::from_absolute_path(&fixture.directory).unwrap();
    let path = ManifestNamingScheme::V1.manifest_path(&base, manifest.version);
    let mut writer = store.create(&path).await.unwrap();
    let position = write_manifest(&mut writer, &mut manifest, None)
        .await
        .unwrap();
    writer
        .write_magics(position, MAJOR_VERSION, MINOR_VERSION, MAGIC)
        .await
        .unwrap();
    writer.shutdown().await.unwrap();

    let error = Dataset::open(&fixture.uri).await.unwrap_err();
    assert!(matches!(error, Error::NotSupported { .. }), "{error}");
}
