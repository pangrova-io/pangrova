//! Real official modern Lance file grammar adapter; no dataset latest discovery,
//! no direct local fast path, and no activation of a new product write route.
use std::{ops::Range, sync::Arc};

use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;
#[cfg(feature = "snapshot-reader")]
use arrow_schema::SchemaRef;
use futures::StreamExt;
use lance_core::{cache::LanceCache, datatypes::Schema, Error, Result};
use lance_encoding::decoder::{DecoderPlugins, FilterExpression};
#[cfg(test)]
use lance_file::writer::{FileWriteSummary, FileWriterOptions};
use lance_file::{
    reader::{FileReader, FileReaderOptions, ReaderProjection},
    version::ConcreteFileVersion,
    versions,
};
#[cfg(test)]
use lance_io::object_store::ObjectStore as LanceStore;
use lance_io::{
    scheduler::{ScanScheduler, SchedulerConfig},
    utils::CachedFileSize,
    ReadBatchParams,
};
#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
use lance_table::format::{DataFile, Manifest};
#[cfg(test)]
use object_store::path::Path;

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
use crate::table::accepted_objects::{physical_field_map, AcceptedObjects, DataFileLocation};
use crate::storage::exact_object::{ExactObject, ExactReadOnlyStore, MetadataReadBudget};

const IO_BUDGET: u64 = 8 * 1024 * 1024;
pub(crate) const METADATA_BUDGET: u64 = 64 * 1024 * 1024;

pub(crate) fn legacy_digest(schema: &ArrowSchema) -> Result<[u8; 32]> {
    crate::blob::contract::require_physical_file_schema(schema).map_err(Error::invalid_input)?;
    physical_shape_digest(schema)
}

/// Historical physical shape only. A match is not semantic format admission:
/// the Blob observer verifies the actual tagged SDK manifest and independently
/// computes its metadata-preserving V3 identity before returning evidence.
pub(crate) fn physical_shape_digest(schema: &ArrowSchema) -> Result<[u8; 32]> {
    let c_schema = arrow_schema::ffi::FFI_ArrowSchema::try_from(schema)?;
    let normalized = unsafe {
        crate::schema::physical_schema_identity::import_c_schema(std::ptr::from_ref(&c_schema).cast())
    }
    .map_err(|error| Error::invalid_input(error.to_string()))?;
    crate::schema::physical_schema_identity::try_fingerprint(&normalized)
        .map_err(|error| Error::invalid_input(error.to_string()))
}

/// Open the exact physical revision through the SDK's object-store scheduler.
/// The byte budget is active through all metadata IO, then the data path uses
/// a separate bounded scheduler and per-request exact range checks.
pub(crate) async fn open_exact_file(
    object: ExactObject,
    expected_version: ConcreteFileVersion,
    expected_rows: u64,
    expected_legacy_schema: Option<[u8; 32]>,
    metadata_budget: u64,
) -> Result<FileReader> {
    let reader = open_scoped_file(
        object,
        expected_version,
        expected_rows,
        None,
        metadata_budget,
    )
    .await?;
    if let Some(expected) = expected_legacy_schema {
        if !matches!(
            expected_version,
            ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_1
        ) {
            return Err(Error::invalid_input(
                "Modern semantic schema must not use a legacy physical digest",
            ));
        }
        let schema: ArrowSchema = reader.schema().as_ref().into();
        if legacy_digest(&schema)? != expected {
            return Err(Error::invalid_input(
                "Physical file schema differs from historical V1 fence",
            ));
        }
    }
    Ok(reader)
}

/// Open an ordinary immutable physical FILE using its original table
/// snapshot's byte size and row interval. The provider observation is local
/// to this open stream; it cannot become a retained snapshot receipt or
/// select a versioned table member. All ranges remain pinned to that same
/// observation during this scan.
#[cfg(feature = "native-read-abi")]
pub(crate) async fn open_ordinary_file(
    storage: &crate::storage::execution_context::StorageContext,
    uri: &str,
    expected_size: u64,
    scan: &crate::canonical::pangrova::protocol::v2::PhysicalFileScanDetail,
) -> Result<FileReader> {
    use crate::table::control_metadata::{observe, read_exact_range_observed};
    if expected_size < 40 || scan.row_start > scan.row_end || scan.row_end > scan.physical_rows {
        return Err(Error::invalid_input("Physical file requires exact size and bounded row interval"));
    }
    let (store, path) = storage.ordinary_object_store(uri).await
        .map_err(Error::invalid_input)?;
    let observed = observe(store.as_ref(), &path, None).await?;
    if observed.size != expected_size {
        return Err(Error::invalid_input("Physical file size differs from its table snapshot"));
    }
    let budget = MetadataReadBudget::new(METADATA_BUDGET);
    // Preserve the original finite footer grammar and limits before the
    // official file reader allocates/decodes column metadata.
    budget.charge(40)?;
    let footer = read_exact_range_observed(
        store.as_ref(), &observed, expected_size - 40..expected_size, 40, Default::default(),
    ).await?.bytes().await?;
    if &footer[36..40] != b"LANC" {
        return Err(Error::invalid_input("Physical file has invalid Lance footer magic"));
    }
    let version = ConcreteFileVersion::from_footer_numbers(
        u16::from_le_bytes(footer[32..34].try_into().unwrap()),
        u16::from_le_bytes(footer[34..36].try_into().unwrap()),
    )?;
    if !matches!(version, ConcreteFileVersion::V2_0 | ConcreteFileVersion::V2_1) {
        return Err(Error::invalid_input("Unsupported ordinary physical file format"));
    }
    let globals = u32::from_le_bytes(footer[24..28].try_into().unwrap()) as u64;
    let columns = u32::from_le_bytes(footer[28..32].try_into().unwrap());
    let global_start = u64::from_le_bytes(footer[16..24].try_into().unwrap());
    let global_bytes = globals * 16;
    if globals == 0 || columns == 0 || columns > 4096
        || global_start > expected_size - 40
        || global_bytes > expected_size - 40 - global_start
        || global_bytes > METADATA_BUDGET
    {
        return Err(Error::invalid_input("Physical footer metadata offsets violate their bounds"));
    }
    budget.charge(16)?;
    let first_global = read_exact_range_observed(
        store.as_ref(), &observed, global_start..global_start + 16, 16, Default::default(),
    ).await?.bytes().await?;
    let schema_start = u64::from_le_bytes(first_global[..8].try_into().unwrap());
    if schema_start > global_start || expected_size - schema_start > METADATA_BUDGET {
        return Err(Error::invalid_input("Physical metadata exceeds the 64 MiB bound"));
    }
    let object = ExactObject::new(store, observed, METADATA_BUDGET as usize)?;
    let reader = open_scoped_file_with_budget(object, version, scan.physical_rows, None, budget).await?;
    let schema: ArrowSchema = reader.schema().as_ref().into();
    crate::blob::contract::require_physical_file_schema(&schema).map_err(Error::invalid_input)?;
    Ok(reader)
}

/// The modern raw-file self-described schema is insufficient for Blob V2:
/// use the exact accepted manifest's logical field IDs and physical mapping,
/// following the official dataset fragment reader. Never infer the mapping
/// from an identifier, a newer manifest, or the flattened file schema.
// Only the independent descriptor fixture reads an entire, unmodified carrier.
#[cfg(all(test, feature = "physical-fixtures"))]
pub(crate) async fn open_exact_blob_file(
    objects: &AcceptedObjects,
    manifest: &Manifest,
    fragment_id: u64,
    columns: &[&str],
    blob_column: &str,
    metadata_budget: u64,
) -> Result<(FileReader, u32, DataFileLocation)> {
    let fragment = manifest.fragments.iter().find(|f| f.id == fragment_id)
        .ok_or_else(|| Error::invalid_input("Unknown accepted fragment"))?;
    if fragment.deletion_file.is_some() {
        return Err(Error::invalid_input("Full Blob carrier requires an unmodified fragment"));
    }
    open_blob_carrier(objects, manifest, fragment, columns, blob_column, metadata_budget).await
}

/// Consume an already resolved visible row. Unlike a whole-file reader,
/// this API exposes just the descriptor at that row's physical address.
#[cfg(feature = "snapshot-reader")]
pub(crate) async fn read_visible_blob_row(
    objects: &AcceptedObjects,
    manifest: &Manifest,
    snapshot: &str,
    row: &crate::read::row_lineage::SnapshotRow,
    column: &str,
    metadata_budget: u64,
) -> Result<(RecordBatch, DataFileLocation)> {
    read_visible_blob_row_with_budget(objects, manifest, snapshot, row, column,
        MetadataReadBudget::new(metadata_budget)).await
}

/// Share one metadata budget across selected lineage/deletion and the
/// physical Blob descriptor carrier.
#[cfg(feature = "snapshot-reader")]
pub(crate) async fn read_visible_blob_row_with_budget(
    objects: &AcceptedObjects,
    manifest: &Manifest,
    snapshot: &str,
    row: &crate::read::row_lineage::SnapshotRow,
    column: &str,
    metadata_budget: MetadataReadBudget,
) -> Result<(RecordBatch, DataFileLocation)> {
    use futures::TryStreamExt;
    objects.require_manifest(manifest)?;
    if !row.belongs_to(objects) || row.snapshot() != snapshot {
        return Err(Error::invalid_input("Blob row differs from the accepted snapshot"));
    }
    let address = row.address();
    let index = crate::read::fragment_page::find_fragment(&manifest.fragments, u64::from(address.fragment_id()))
        .ok_or_else(|| Error::invalid_input("Unknown accepted Blob fragment"))?;
    let fragment = &manifest.fragments[index];
    if let Some(deletion) = fragment.deletion_file.as_ref().filter(|d| !d.is_inline()) {
        let path = objects.deletion_path(manifest, fragment.id, deletion)?;
        objects.require(deletion.base_id, &path)?.verify().await?;
    }
    let (reader, _, location) =
        open_blob_carrier_with_budget(objects, manifest, fragment, &[column], column, metadata_budget).await?;
    let (_, mut batches) = read_accepted_indices(&reader, &[address.row_offset()]).await?;
    let batch = batches.try_next().await?
        .filter(|batch| batch.num_rows() == 1 && batch.num_columns() == 1)
        .ok_or_else(|| Error::invalid_input("Exact Blob selection did not return one descriptor"))?;
    if batches.try_next().await?.is_some() {
        return Err(Error::invalid_input("Exact Blob selection emitted more than one descriptor"));
    }
    Ok((batch, location))
}

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
async fn open_blob_carrier(
    objects: &AcceptedObjects,
    manifest: &Manifest,
    fragment: &lance_table::format::Fragment,
    columns: &[&str],
    blob_column: &str,
    metadata_budget: u64,
) -> Result<(FileReader, u32, DataFileLocation)> {
    open_blob_carrier_with_budget(objects, manifest, fragment, columns, blob_column,
        MetadataReadBudget::new(metadata_budget)).await
}

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
async fn open_blob_carrier_with_budget(
    objects: &AcceptedObjects,
    manifest: &Manifest,
    fragment: &lance_table::format::Fragment,
    columns: &[&str],
    blob_column: &str,
    metadata_budget: MetadataReadBudget,
) -> Result<(FileReader, u32, DataFileLocation)> {
    if !fragment.overlays.is_empty() {
        return Err(Error::invalid_input("Blob row overlays are not supported"));
    }
    let rows = fragment
        .physical_rows
        .ok_or_else(|| Error::invalid_input("Unknown accepted fragment row count"))?
        as u64;
    let schema = manifest.schema.project(columns)?;
    let payload = schema
        .fields
        .iter()
        .find(|field| field.name == blob_column && field.is_blob_v2())
        .ok_or_else(|| Error::invalid_input("Expected accepted semantic Blob field"))?;
    let field_id =
        u32::try_from(payload.id).map_err(|_| Error::invalid_input("Invalid accepted field ID"))?;
    let mut files = fragment.files.iter().filter(|file| {
        schema
            .fields
            .iter()
            .all(|field| file.fields.contains(&field.id))
    });
    let file = files.next().ok_or_else(|| {
        Error::invalid_input("No accepted physical file contains this projection")
    })?;
    if files.next().is_some() {
        return Err(Error::invalid_input("Ambiguous accepted physical file"));
    }
    if file.file_version()? != ConcreteFileVersion::V2_2 {
        return Err(Error::invalid_input("Accepted Blob file is not V2.2"));
    }
    let object = objects.file(manifest, file)?;
    // The exact opened object is the carrier for this descriptor. Carry its
    // original base, path and row bound forward; do not select the file again
    // when a consumer later resolves an inline or sidecar payload.
    let location = DataFileLocation {
        base: file.base_id,
        path: object.location().clone(),
        physical_rows: rows,
    };
    let projection = blob_projection(schema, file)?;
    let reader = open_scoped_file_with_budget(
        object,
        ConcreteFileVersion::V2_2,
        rows,
        Some(projection),
        metadata_budget,
    )
    .await?;
    Ok((reader, field_id, location))
}

#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
fn blob_projection(mut schema: Schema, file: &DataFile) -> Result<ReaderProjection> {
    // Hidden signed lineage IDs may coexist in the accepted physical file.
    // They must not become user field IDs through a lossy integer cast.
    let mapping = physical_field_map(file)?
        .into_iter()
        .filter_map(|(field, column)| u32::try_from(field).ok().map(|field| (field, column)))
        .collect();
    for field in &mut schema.fields {
        field.unload_blobs_recursive();
    }
    versions::reader_projection_from_field_ids(ConcreteFileVersion::V2_2, &schema, &mapping)
}

async fn open_scoped_file(
    object: ExactObject,
    expected_version: ConcreteFileVersion,
    expected_rows: u64,
    base_projection: Option<ReaderProjection>,
    metadata_budget: u64,
) -> Result<FileReader> {
    if metadata_budget == 0 || metadata_budget > METADATA_BUDGET {
        return Err(Error::invalid_input(
            "Physical file has invalid metadata budget",
        ));
    }
    open_scoped_file_with_budget(
        object,
        expected_version,
        expected_rows,
        base_projection,
        MetadataReadBudget::new(metadata_budget),
    )
    .await
}

pub(crate) async fn open_scoped_file_with_budget(
    object: ExactObject,
    expected_version: ConcreteFileVersion,
    expected_rows: u64,
    base_projection: Option<ReaderProjection>,
    metadata_budget: MetadataReadBudget,
) -> Result<FileReader> {
    if object.size() < 40
        || metadata_budget.remaining() == 0
        || metadata_budget.remaining() > METADATA_BUDGET
    {
        return Err(Error::invalid_input(
            "Physical file has invalid size or metadata budget",
        ));
    }
    object.verify().await?;
    let path = object.location().clone();
    let size = object.size();
    let scoped = Arc::new(ExactReadOnlyStore::with_budget(object, metadata_budget));
    // This intentionally uses SDK object readers, not a local direct path;
    // every range must pass through the receipt-backed storage SPI.
    let sdk = crate::storage::sdk::scoped_lance_store(scoped.clone());
    let scheduler = ScanScheduler::new(Arc::new(sdk), SchedulerConfig::new(IO_BUDGET));
    let file = scheduler
        .open_file(&path, &CachedFileSize::new(size))
        .await?;
    let reader = FileReader::try_open(
        file,
        base_projection,
        Arc::new(DecoderPlugins::default()),
        &LanceCache::no_cache(),
        FileReaderOptions {
            read_chunk_size: IO_BUDGET,
            batch_size_bytes: Some(IO_BUDGET),
            ..Default::default()
        },
    )
    .await?;
    let metadata = reader.metadata();
    if reader.version() != expected_version
        || reader.num_rows() != expected_rows
        || metadata.file_size() != size
    {
        return Err(Error::invalid_input(
            "Physical file version, row count or byte size differs from receipt",
        ));
    }
    scoped.allow_data_reads();
    Ok(reader)
}

pub(crate) async fn read_projected(
    reader: &FileReader,
    columns: &[&str],
    interval: Range<u64>,
    batch_rows: u32,
) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
    if columns.is_empty()
        || interval.start >= interval.end
        || interval.end > reader.num_rows()
        || batch_rows == 0
        || batch_rows > 1_048_576
    {
        return Err(Error::invalid_input(
            "Invalid bounded physical row interval or projection",
        ));
    }
    // The C ABI requests exact top-level names, not SDK nested path expressions.
    // Keep the physical field IDs and full child trees from the opened file.
    let full = reader.schema();
    let fields = columns
        .iter()
        .map(|column| {
            full.fields
                .iter()
                .find(|field| field.name.as_str() == *column)
                .cloned()
                .ok_or_else(|| Error::invalid_input(format!("Unknown physical field: {column}")))
        })
        .collect::<Result<Vec<_>>>()?;
    let selected = Schema {
        fields,
        metadata: full.metadata.clone(),
    };
    // This is the official SDK mapping for the opened version's complete schema.
    // Structural layouts use -1 for virtual parent fields, not physical columns.
    let (field_ids, column_indices) = versions::data_file_columns(reader.version(), full);
    let mapping = field_ids
        .into_iter()
        .zip(column_indices)
        .filter_map(|(field_id, column_index)| {
            (column_index >= 0).then_some((field_id as u32, column_index as u32))
        })
        .collect();
    let projection =
        versions::reader_projection_from_field_ids(reader.version(), &selected, &mapping)?;
    let ranges: Arc<[Range<u64>]> = Arc::from(vec![interval]);
    let stream = reader
        .read_stream_projected(
            ReadBatchParams::Ranges(ranges),
            batch_rows,
            1,
            projection,
            FilterExpression::no_filter(),
        )
        .await?;
    Ok(stream
        .map(|result| result.map_err(|error| Error::invalid_input(error.to_string())))
        .boxed())
}

/// Read only the base projection derived from the accepted manifest. Rebuilding
/// it from the raw file schema would lose semantic Blob descriptor children.
#[cfg(any(feature = "physical-fixtures", feature = "snapshot-reader"))]
pub(crate) async fn read_accepted_projection(
    reader: &FileReader,
    interval: Range<u64>,
    batch_rows: u32,
) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
    if interval.start >= interval.end
        || interval.end > reader.num_rows()
        || batch_rows == 0
        || batch_rows > 1_048_576
    {
        return Err(Error::invalid_input(
            "Invalid bounded physical row interval",
        ));
    }
    let stream = reader
        .read_stream(
            ReadBatchParams::Ranges(Arc::from(vec![interval])),
            batch_rows,
            1,
            FilterExpression::no_filter(),
        )
        .await?;
    Ok(stream
        .map(|result| result.map_err(|error| Error::invalid_input(error.to_string())))
        .boxed())
}

/// Bounded scattered physical selections, already authorized by the exact
/// stable-row index. The caller supplies strictly ordered unique offsets.
#[cfg(feature = "snapshot-reader")]
pub(crate) async fn read_accepted_indices(
    reader: &FileReader,
    offsets: &[u32],
) -> Result<(
    SchemaRef,
    futures::stream::BoxStream<'static, Result<RecordBatch>>,
)> {
    if offsets.is_empty()
        || offsets.len() > 4096
        || offsets.windows(2).any(|pair| pair[0] >= pair[1])
        || offsets
            .last()
            .is_some_and(|offset| u64::from(*offset) >= reader.num_rows())
    {
        return Err(Error::invalid_input(
            "Invalid bounded accepted physical selection",
        ));
    }
    // Ordered visible pages without gaps are already a single exact range.
    // Keep that representation for the SDK's range scheduler instead of
    // allocating one index per row (then the decoder's u64 index vector).
    // The strict increasing and terminal-bound checks above prove that this
    // range contains exactly the original selected offsets and no others.
    let start = u64::from(offsets[0]);
    let stop = u64::from(*offsets.last().unwrap()) + 1;
    let selection = if stop - start == offsets.len() as u64 {
        ReadBatchParams::Ranges(Arc::from(vec![start..stop]))
    } else {
        ReadBatchParams::Indices(arrow_array::UInt32Array::from(offsets.to_vec()))
    };
    let stream = reader
        .read_stream(selection, 1024, 1, FilterExpression::no_filter())
        .await?;
    let schema = stream.schema();
    Ok((
        schema,
        stream
            .map(|result| result.map_err(|error| Error::invalid_input(error.to_string())))
            .boxed(),
    ))
}

/// Exact old-format writer selection, not release-policy Stable/Next. In this
/// proof the destination is an isolated fixture; real publication still needs
/// the governing task ownership and provider revision receipt.
#[cfg(test)]
async fn write_legacy(
    store: &LanceStore,
    path: &Path,
    schema: &ArrowSchema,
    batches: &[RecordBatch],
) -> Result<FileWriteSummary> {
    legacy_digest(schema)?;
    let schema = Schema::try_from(schema)?;
    let mut writer = versions::create_writer(
        ConcreteFileVersion::V2_0,
        store.create(path).await?,
        schema,
        FileWriterOptions {
            data_cache_bytes: Some(IO_BUDGET),
            max_page_bytes: Some(IO_BUDGET),
            keep_original_array: Some(false),
        },
    )?;
    for batch in batches {
        if let Err(error) = writer.write_batch(batch).await {
            writer.abort().await;
            return Err(error);
        }
    }
    writer.finish().await
}

#[cfg(test)]
#[path = "../../sdk-tests/modern-catalog/src/physical_file/tests.rs"]
mod tests;


/// Same physical format contract in metadata-only planning and actual, independently admitted row reading.
pub(crate) fn ordinary_sql_scalar_schema(schema:&arrow_schema::Schema)->bool {
    use arrow_schema::DataType as T;
    !schema.fields().is_empty() && schema.fields().iter().all(|f|
        !f.metadata().keys().any(|k|k.starts_with("ARROW:extension:") || k.starts_with("lance:blob"))
        && matches!(f.data_type(),T::Boolean|T::Int8|T::Int16|T::Int32|T::Int64|T::Float32|T::Float64|
                    T::Utf8|T::LargeUtf8|T::Date32|T::Timestamp(_,_)|T::Decimal128(_,_)))
}
