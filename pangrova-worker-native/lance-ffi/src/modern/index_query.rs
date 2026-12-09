//! Private exact-selected scalar index execution. The official SDK owns
//! query planning and semantics, while the original retained receipt scope
//! owns every physical read. No connector capability or C ABI is added.
use super::*;

use datafusion_common::ScalarValue;
use arrow_array::UInt64Array;
use lance::{dataset::{builder::DatasetBuilder, TakeBuilder}, index::DatasetIndexInternalExt, session::Session, Dataset};
use lance_index::{metrics::NoOpMetricsCollector, scalar::{SargableQuery, SearchResult}};
use lance_file::reader::FileReaderOptions;

const MAX_QUERY_ROWS: u64 = 4096;
const MAX_QUERY_FRAGMENTS: usize = 64;
const SDK_IO_BYTES: u64 = 4 * 1024 * 1024;

// Private row-address set is bound to exactly the selected immutable
// generation. The bounded result may be paged without rediscovering or
// reopening another index.
pub(crate) struct IndexedRowAddresses {
    pub(crate) version: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) segment_uuid: uuid::Uuid,
    addresses: Vec<u64>,
    scope: AcceptedScalarQuery,
    decoded_budget: usize,
}

pub(crate) struct IndexedRowAddressPage<'a> {
    pub(crate) total_matches: usize,
    pub(crate) addresses: &'a [u64],
    pub(crate) next_offset: Option<usize>,
}

/// Actual projected native rows with the same selected immutable address
/// ordering. The Arrow batch includes the official physical row-address
/// column, verified against its sealed result selection.
pub(crate) struct IndexedRowBatchPage {
    pub(crate) version: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) segment_uuid: uuid::Uuid,
    pub(crate) total_matches: usize,
    pub(crate) batch: RecordBatch,
    pub(crate) next_offset: Option<usize>,
}

impl IndexedRowAddresses {
    pub(crate) fn page(
        &self,
        manifest_sha256: [u8; 32],
        offset: usize,
        page_size: usize,
    ) -> Result<IndexedRowAddressPage<'_>> {
        if manifest_sha256 != self.manifest_sha256 || offset > self.addresses.len()
            || page_size == 0 || page_size > MAX_INDEX_PAGE_SEGMENTS
        {
            return Err(invalid("Invalid accepted index row address page"));
        }
        let end = offset.saturating_add(page_size).min(self.addresses.len());
        Ok(IndexedRowAddressPage {
            total_matches: self.addresses.len(),
            addresses: &self.addresses[offset..end],
            next_offset: (end < self.addresses.len()).then_some(end),
        })
    }

    /// Read a bounded fixed-width logical projection of this same query's
    /// actual sealed addresses. Keep one SDK/store owner and aggregate I/O
    /// budget across all result pages; do not re-open the source or execute
    /// the search again when the consumer advances its cursor.
    pub(crate) async fn read_page(
        &self,
        manifest_sha256: [u8; 32],
        offset: usize,
        page_size: usize,
        columns: &[&str],
    ) -> Result<IndexedRowBatchPage> {
        if page_size == 0 || page_size > MAX_INDEX_PAGE_SEGMENTS
            || columns.is_empty() || columns.len() > MAX_FIELDS
            || columns.contains(&lance_core::ROW_ADDR)
        {
            return Err(invalid("Invalid bounded index result projection"));
        }
        let projection = select_schema(self.scope.dataset.manifest(), columns)?;
        let logical_schema = Schema::from(&projection);
        if logical_schema.fields().iter().any(|field| field.data_type() != &DataType::Int64) {
            return Err(invalid("Selected index result projection requires admitted fixed-width fields"));
        }
        // One signed Int64 per projected field plus the physical uint64
        // address, with a conservative byte allowance for validity masks.
        let row_bytes = (columns.len() + 1) * (std::mem::size_of::<i64>() + 1);
        let admitted_rows = page_size.min(self.decoded_budget / row_bytes);
        if admitted_rows == 0 {
            return Err(invalid("Selected index result exceeds its decoded byte budget"));
        }
        let page = self.page(manifest_sha256, offset, admitted_rows)?;
        self.scope.manifest_object.verify().await?;
        let mut fields = logical_schema.fields().iter().cloned().collect::<Vec<_>>();
        fields.push(Arc::new(Field::new(lance_core::ROW_ADDR, DataType::UInt64, false)));
        let output_schema = Arc::new(Schema::new_with_metadata(fields, logical_schema.metadata().clone()));
        let batch = if page.addresses.is_empty() {
            RecordBatch::new_empty(output_schema)
        } else {
            let batch = TakeBuilder::try_new_from_ids(
                Arc::new(self.scope.dataset.clone()),
                page.addresses.to_vec(),
                projection.into(),
            )?.with_row_address(true).execute().await?;
            let actual = batch.column_by_name(lance_core::ROW_ADDR)
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| invalid("SDK index result lacks its physical address identity"))?;
            if batch.num_rows() != page.addresses.len()
                || actual.null_count() != 0
                || actual.values().as_ref() != page.addresses
                || batch.num_columns() != output_schema.fields().len()
            {
                return Err(invalid("SDK index result differs from the exact accepted address page"));
            }
            // Preserve exact requested logical ordering and field metadata,
            // while validating the SDK returned each typed field.
            let arrays = output_schema.fields().iter().map(|field| {
                batch.column_by_name(field.name())
                    .filter(|column| column.data_type() == field.data_type())
                    .cloned()
                    .ok_or_else(|| invalid("SDK index result differs from its typed projection"))
            }).collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(output_schema, arrays)?
        };
        if batch.get_array_memory_size() > self.decoded_budget {
            return Err(invalid("SDK index result exceeds its decoded byte budget"));
        }
        Ok(IndexedRowBatchPage {
            version: self.version,
            manifest_sha256,
            segment_uuid: self.segment_uuid,
            total_matches: page.total_matches,
            batch,
            next_offset: page.next_offset,
        })
    }

}

struct AcceptedScalarQuery {
    dataset: Dataset,
    owner: Arc<ExactReadOnlyStore>,
    manifest_object: ExactObject,
    index_paths: Vec<Path>,
    field_name: String,
    segment_name: String,
    segment_uuid: uuid::Uuid,
    fragments: Vec<(u32, u64)>,
    rows: u64,
}

impl AcceptedScalarQuery {
    fn require_index_consumption(&self) -> Result<()> {
        for path in &self.index_paths {
            if self.owner.read_selected_bytes(path)? {
                return Ok(());
            }
        }
        Err(invalid("Selected scalar query did not consume its exact index bytes"))
    }
}

impl SnapshotReadSession {
    /// Select the single complete segment for this requested field, not
    /// the first segment in the dataset. Other independent field indexes
    /// remain ordinary declarations and are never granted read receipts.
    /// Keep both passes bounded by the original immutable metadata pages.
    async fn select_single_field_segment(
        &self,
        manifest_sha256: [u8; 32],
        field_id: i32,
    ) -> Result<(usize, &IndexMetadata)> {
        let mut selected = None;
        let mut offset = 0;
        loop {
            let page = self.index_inventory_page(
                manifest_sha256, offset, MAX_INDEX_PAGE_SEGMENTS,
            ).await?;
            for (relative, segment) in page.segments.iter().enumerate() {
                if !segment.fields.contains(&field_id) {
                    continue;
                }
                if segment.fields.as_slice() != [field_id] || selected.is_some() {
                    return Err(invalid("Selected scalar field does not have one unambiguous segment"));
                }
                selected = Some((offset + relative, segment));
            }
            let Some(next) = page.next_offset else { break; };
            offset = next;
        }
        let (ordinal, segment) = selected
            .ok_or_else(|| invalid("Selected scalar field has no complete index segment"))?;

        // The key field can be independent of the other dataset indexes,
        // but the requested logical index itself must still have exactly
        // one contributor. Do not query a subset of similarly named
        // or physically aliased segments.
        offset = 0;
        loop {
            let page = self.index_inventory_page(
                manifest_sha256, offset, MAX_INDEX_PAGE_SEGMENTS,
            ).await?;
            if page.segments.iter().enumerate().any(|(relative, other)|
                offset + relative != ordinal && (other.name == segment.name || other.uuid == segment.uuid))
            {
                return Err(invalid("Selected scalar logical index has more than one segment contributor"));
            }
            let Some(next) = page.next_offset else { break; };
            offset = next;
        }
        Ok((ordinal, segment))
    }

    /// Shared positive authority for exact integer scalar operations. The
    /// selected immutable single segment must cover the entire ordinary
    /// snapshot, and all its actual declared receipts must be admitted.
    async fn open_indexed_i64(
        &self,
        manifest_sha256: [u8; 32],
        field_id: i32,
    ) -> Result<AcceptedScalarQuery> {
        if !self.manifest.base_paths.is_empty()
            || self.manifest.branch.is_some()
            || self.manifest.has_managed_blobs()
            || self.manifest.uses_stable_row_ids()
            || self.manifest.fragments.is_empty()
            || self.manifest.fragments.len() > MAX_QUERY_FRAGMENTS
        {
            return Err(invalid("Selected scalar query requires its bounded ordinary snapshot"));
        }
        let (segment_offset, segment) = self.select_single_field_segment(manifest_sha256, field_id).await?;
        if segment.base_id.is_some()
            || segment.dataset_version > self.manifest.version
        {
            return Err(invalid("Selected index differs from the accepted scalar field"));
        }
        let field = self.manifest.schema.fields.iter()
            .find(|field| field.id == field_id)
            .ok_or_else(|| invalid("Selected scalar field is absent from the accepted schema"))?;
        let schema = self.schema();
        let arrow = schema.field_with_name(&field.name)?;
        if arrow.data_type() != &DataType::Int64
            || field.name.is_empty()
            || !field.name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(invalid("Selected scalar query requires a supported integer field"));
        }

        let mut fragments = Vec::with_capacity(self.manifest.fragments.len());
        let mut rows = 0u64;
        let mut objects = HashMap::new();
        objects.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        for fragment in self.manifest.fragments.iter() {
            if fragment.deletion_file.is_some() || !fragment.overlays.is_empty() {
                return Err(invalid("Selected scalar query does not admit mutation/remap state"));
            }
            let physical_rows = fragment.physical_rows
                .ok_or_else(|| invalid("Selected scalar scope lacks exact physical rows"))? as u64;
            rows = rows.checked_add(physical_rows)
                .ok_or_else(|| invalid("Selected scalar scope row count exceeds its bound"))?;
            if rows > self.row_budget.min(MAX_QUERY_ROWS) {
                return Err(invalid("Selected scalar scope exceeds its decoded row budget"));
            }
            fragments.push((u32::try_from(fragment.id)
                .map_err(|_| invalid("Selected scalar scope fragment id is out of range"))?, physical_rows));
            for file in fragment.files.iter() {
                let receipt = self.objects.file(&self.manifest, file)?;
                objects.insert(receipt.location().clone(), receipt);
            }
        }
        let coverage = segment.fragment_bitmap.as_ref()
            .ok_or_else(|| invalid("Selected scalar segment has unknown coverage"))?;
        if coverage.len() != fragments.len() as u64
            || fragments.iter().any(|(id, _)| !coverage.contains(*id))
        {
            return Err(invalid("Selected scalar segment does not cover the whole snapshot"));
        }

        let index_page = self.index_file_page(manifest_sha256, segment_offset, 0, MAX_INDEX_FILE_PAGE).await?
            .ok_or_else(|| invalid("Selected scalar index file declarations are unavailable"))?;
        if index_page.next_offset.is_some() || index_page.files.is_empty() {
            return Err(invalid("Selected scalar query exceeds its bounded index file inventory"));
        }
        let index_paths = index_page.files.iter()
            .map(|receipt| receipt.location().clone()).collect::<Vec<_>>();
        for receipt in index_page.files {
            objects.insert(receipt.location().clone(), receipt.clone());
        }
        if objects.len() > MAX_PARTITION_REQUIREMENTS {
            return Err(invalid("Selected scalar query exceeds its exact receipt budget"));
        }
        self.manifest_object.verify().await?;
        let base = self.objects.root(None)?.clone();
        let location = ManifestLocation {
            version: self.manifest.version,
            path: self.manifest_object.location().clone(),
            size: Some(self.manifest_object.size()),
            naming_scheme: ManifestNamingScheme::V1,
            e_tag: None,
            identity: Some(self.membership.id().to_owned()),
            last_modified: None,
        };
        let resolver = Arc::new(crate::modern_managed_read::CatalogReadResolver::new(
            base.clone(), location,
        ));
        // The one bounded receipt inventory backs the entire SDK operation,
        // including index metadata, index payload and any exact data reads.
        let owner = Arc::new(ExactReadOnlyStore::with_inventory(objects, self.metadata_budget)?);
        let sdk = Arc::new(crate::storage_sdk::scoped_lance_store(owner.clone()));
        let session = Arc::new(Session::new(0, SDK_IO_BYTES as usize, Default::default()));
        let dataset = DatasetBuilder::load_by_uri(
            session,
            Some(self.manifest.clone()),
            Some(FileReaderOptions {
                read_chunk_size: SDK_IO_BYTES,
                batch_size_bytes: Some(SDK_IO_BYTES),
                ..Default::default()
            }),
            "pangrova-exact://selected/".to_owned(),
            Some(self.manifest.version),
            sdk,
            base,
            resolver,
            None,
            None,
        ).await?;
        if dataset.version_id() != self.manifest.version
            || dataset.manifest().tag != self.manifest.tag
        {
            return Err(invalid("SDK scalar query differs from the accepted snapshot"));
        }
        Ok(AcceptedScalarQuery {
            dataset,
            owner,
            manifest_object: self.manifest_object.clone(),
            index_paths,
            field_name: field.name.clone(),
            segment_name: segment.name.clone(),
            segment_uuid: segment.uuid,
            fragments,
            rows,
        })
    }

    /// Official exact named/UUID-scoped integer scalar count.
    pub(crate) async fn count_indexed_i64(
        &self,
        manifest_sha256: [u8; 32],
        field_id: i32,
        value: i64,
    ) -> Result<u64> {
        let scope = self.open_indexed_i64(manifest_sha256, field_id).await?;
        let fragment_ids = scope.fragments.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        // The only predicate inputs are the accepted simple field name and
        // a typed i64 value; the native call never accepts arbitrary SQL.
        let filter = format!("\"{}\" = {value}", scope.field_name);
        let count = scope.dataset.count_indexed_rows(
            &scope.segment_name, &filter, Some(&[scope.segment_uuid]), Some(&fragment_ids),
        ).await?;
        scope.require_index_consumption()?;
        if count > scope.rows {
            return Err(invalid("Selected scalar count exceeds its accepted row scope"));
        }
        Ok(count)
    }

    /// Direct official scalar segment search. No scanner can choose an
    /// alternate index or silently fall back to an ordinary scan.
    /// The pinned SDK's lower-level query interface is confined to this
    /// private module; no SDK result type or API crosses the Native boundary.
    pub(crate) async fn indexed_i64_addresses(
        &self,
        manifest_sha256: [u8; 32],
        field_id: i32,
        value: i64,
    ) -> Result<IndexedRowAddresses> {
        let scope = self.open_indexed_i64(manifest_sha256, field_id).await?;
        let index = scope.dataset.open_scalar_index(
            &scope.field_name, &scope.segment_uuid, &NoOpMetricsCollector,
        ).await?;
        let query = SargableQuery::Equals(ScalarValue::Int64(Some(value)));
        let SearchResult::Exact(selection) = index.search(&query, &NoOpMetricsCollector).await?
        else {
            return Err(invalid("Selected scalar query did not return an exact result"));
        };
        scope.require_index_consumption()?;
        let matches = selection.len()
            .filter(|count| *count <= scope.rows)
            .ok_or_else(|| invalid("Selected scalar result lacks a bounded exact cardinality"))?;
        // Non-stable row IDs and physical addresses share the same domain.
        // Enumerate the already bounded accepted fragments, not a potentially
        // unbounded/full-fragment bitmap supplied by the index.
        let mut addresses = Vec::with_capacity(matches as usize);
        for &(fragment, rows) in &scope.fragments {
            for offset in 0..rows {
                let address = (u64::from(fragment) << 32) | offset;
                if selection.selected(address) {
                    addresses.push(address);
                }
            }
        }
        if addresses.len() as u64 != matches {
            return Err(invalid("Selected scalar result differs from accepted physical rows"));
        }

        // Re-read the selected key values using the same exact SDK scope
        // before returning row addresses. The index is not an independent
        // data authority, even when its declared result is exact.
        if !addresses.is_empty() {
            let projection = select_schema(&self.manifest, &[scope.field_name.as_str()])?;
            let read_rows = MAX_INDEX_PAGE_SEGMENTS.min(self.decoded_budget / std::mem::size_of::<i64>());
            if read_rows == 0 {
                return Err(invalid("Selected scalar projection lacks a decoded byte budget"));
            }
            for chunk in addresses.chunks(read_rows) {
                let batch = scope.dataset.take_rows(chunk, projection.clone()).await?;
                let values = batch.column_by_name(&scope.field_name)
                    .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
                    .ok_or_else(|| invalid("Selected scalar result lacks its integer projection"))?;
                if batch.num_rows() != chunk.len()
                    || batch.get_array_memory_size() > self.decoded_budget
                    || (0..values.len()).any(|row| values.is_null(row) || values.value(row) != value)
                {
                    return Err(invalid("Selected scalar values differ from the exact index result"));
                }
            }
        }
        Ok(IndexedRowAddresses {
            version: self.manifest.version,
            manifest_sha256,
            segment_uuid: scope.segment_uuid,
            addresses,
            scope,
            decoded_budget: self.decoded_budget,
        })
    }
}
