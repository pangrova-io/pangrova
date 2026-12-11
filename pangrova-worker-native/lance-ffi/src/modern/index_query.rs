//! Private exact-selected scalar index execution. The official SDK owns
//! query planning and semantics, while the original retained receipt scope
//! owns every physical read. No connector capability or C ABI is added.
use super::*;

use datafusion_common::ScalarValue;
use arrow_array::UInt64Array;
use lance::{dataset::{builder::DatasetBuilder, rowids::row_addrs_to_row_ids, TakeBuilder}, index::DatasetIndexInternalExt, session::Session, Dataset};
use lance_index::{metrics::NoOpMetricsCollector, scalar::{SargableQuery, SearchResult}, IndexType};
use lance_file::reader::FileReaderOptions;

pub(crate) const MAX_QUERY_ROWS: u64 = 4096;
pub(super) const MAX_QUERY_FRAGMENTS: usize = 64;
const SDK_IO_BYTES: u64 = 4 * 1024 * 1024;
// Keep both bounded SDK row-domain conversion and the independently validated
// stable scope within the caller's decoded reservation. A current physical
// address is not itself the stable ID, even for one immutable snapshot.
pub(super) const STABLE_IDENTITY_ROW_BYTES: usize = 256;

// Private row-address set is bound to exactly the selected immutable
// generation. The bounded result may be paged without rediscovering or
// reopening another index.
pub(crate) struct IndexedRowAddresses {
    pub(crate) version: u64,
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) segment_uuid: uuid::Uuid,
    addresses: Vec<u64>,
    row_ids: Vec<u64>,
    scope: AcceptedScalarQuery,
    decoded_budget: usize,
}

pub(crate) struct IndexedRowAddressPage<'a> {
    pub(crate) total_matches: usize,
    pub(crate) addresses: &'a [u64],
    // Internal private evidence; a logical SQL projection must not expose hidden row IDs implicitly.
    pub(crate) stable_row_ids: Option<&'a [u64]>,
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
            stable_row_ids: self.scope.stable.then_some(&self.row_ids[offset..end]),
            next_offset: (end < self.addresses.len()).then_some(end),
        })
    }

    pub(crate) fn logical_projection_schema(&self, columns: &[&str]) -> Result<SchemaRef> {
        if columns.is_empty() || columns.len() > MAX_FIELDS
            || columns.contains(&lance_core::ROW_ADDR) || columns.contains(&lance_core::ROW_ID)
        {
            return Err(invalid("Invalid bounded index result projection"));
        }
        let projection = select_schema(self.scope.dataset.manifest(), columns)?;
        let logical_schema = Schema::from(&projection);
        if logical_schema.fields().iter().any(|field| field.data_type() != &DataType::Int64) {
            return Err(invalid("Selected index result projection requires admitted fixed-width fields"));
        }
        Ok(Arc::new(logical_schema))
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
        let logical_schema = self.logical_projection_schema(columns)?;
        let projection = select_schema(self.scope.dataset.manifest(), columns)?;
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
                self.row_ids[offset..offset + page.addresses.len()].to_vec(),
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

pub(crate) struct ScalarIndexPlan {
    pub(crate) segment_uuid: uuid::Uuid,
    pub(crate) rows: u64,
    pub(crate) objects: Vec<PartitionObjectRequirement>,
    segment_name: String,
    pub(crate) field_name: String,
    segment_address_domain: bool,
    stable: bool,
    fragments: Vec<(u32, u64)>,
    index_paths: Vec<Path>,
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
    stable: bool,
    segment_address_domain: bool,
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
                // System remapping/visibility indices are an unqualified
                // dependency of this first bounded stable scalar cohort.
                if self.manifest.uses_stable_row_ids() && lance_index::is_system_index(segment) {
                    return Err(invalid("Stable scalar query has unqualified system index dependencies"));
                }
                if !segment.fields.contains(&field_id) {
                    continue;
                }
                if segment.fields.as_slice() != [field_id] || !segment.covering_fields.is_empty() || selected.is_some() {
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

    pub(crate) fn require_scalar_projection(&self, columns: &[&str]) -> Result<()> {
        if columns.is_empty() || columns.len() > MAX_FIELDS
            || columns.contains(&lance_core::ROW_ADDR) || columns.contains(&lance_core::ROW_ID)
        {
            return Err(invalid("Invalid exact scalar projection"));
        }
        let projection = select_schema(&self.manifest, columns)?;
        if Schema::from(&projection).fields().iter().any(|field| field.data_type() != &DataType::Int64) {
            return Err(invalid("Exact scalar projection requires admitted fixed-width fields"));
        }
        Ok(())
    }

    /// Original metadata-only planning against the accepted immutable manifest.
    /// It chooses one complete scalar segment and reports its finite physical
    /// dependencies. These are requirements, never fresh provider receipts.
    pub(crate) async fn plan_indexed_i64(
        &self,
        manifest_sha256: [u8; 32],
        field_id: i32,
    ) -> Result<ScalarIndexPlan> {
        if !self.manifest.base_paths.is_empty()
            || self.manifest.branch.is_some()
            || self.manifest.has_managed_blobs()
            || self.manifest.fragments.is_empty()
            || self.manifest.fragments.len() > MAX_QUERY_FRAGMENTS
        {
            return Err(invalid("Selected scalar query requires its bounded ordinary snapshot"));
        }
        let stable = self.manifest.uses_stable_row_ids();
        if stable && (self.manifest.reader_feature_flags | self.manifest.writer_feature_flags)
            & (lance_table::feature_flags::FLAG_FRAG_REUSE_WITH_STABLE_ROW_IDS
                | lance_table::feature_flags::FLAG_FRAGMENT_REUSE_INDEX) != 0
        {
            return Err(invalid("Stable scalar query requires an ordinary unremapped snapshot"));
        }
        let (_, segment) = self.select_single_field_segment(manifest_sha256, field_id).await?;
        if segment.base_id.is_some()
            || segment.dataset_version > self.manifest.version
            || (stable && segment.index_details.is_none())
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
        let mut requirements = BTreeMap::new();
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
                let path = self.objects.file_path(&self.manifest, file)?;
                let expected = file.file_size_bytes.get().map(|size| size.get());
                if requirements.insert(path, expected).is_some() {
                    return Err(invalid("Selected scalar scope repeats a physical data object"));
                }
            }
        }
        if rows == 0 {
            return Err(invalid("Selected scalar query requires a nonempty physical population"));
        }
        if stable && (rows as usize).checked_mul(STABLE_IDENTITY_ROW_BYTES)
            .is_none_or(|bytes| bytes >= self.decoded_budget)
        {
            return Err(invalid("Stable scalar identity exceeds its original decoded reservation"));
        }
        let coverage = segment.fragment_bitmap.as_ref()
            .ok_or_else(|| invalid("Selected scalar segment has unknown coverage"))?;
        if coverage.len() != fragments.len() as u64
            || fragments.iter().any(|(id, _)| !coverage.contains(*id))
        {
            return Err(invalid("Selected scalar segment does not cover the whole snapshot"));
        }

        let declared_files = segment.files.as_ref().filter(|files|
            !files.is_empty() && files.len() <= MAX_INDEX_FILE_PAGE)
            .ok_or_else(|| invalid("Selected scalar index file declarations are unavailable or unbounded"))?;
        let mut index_paths = Vec::with_capacity(declared_files.len());
        for file in declared_files {
            let path = self.objects.index_file_path(&self.manifest, segment, file)?;
            if file.size_bytes == 0 || requirements.insert(path.clone(), Some(file.size_bytes)).is_some() {
                return Err(invalid("Selected scalar scope repeats an invalid index object"));
            }
            index_paths.push(path);
        }
        // The old exact query's bound includes its manifest owner. Keep the
        // same aggregate receipt limit and bound the serialized path metadata.
        if requirements.len() >= MAX_PARTITION_REQUIREMENTS {
            return Err(invalid("Selected scalar query exceeds its exact receipt budget"));
        }
        let mut path_bytes = 0usize;
        let objects = requirements.into_iter().map(|(path, expected_bytes)| {
            path_bytes = path_bytes.checked_add(path.as_ref().len())
                .filter(|bytes| *bytes <= MAX_PARTITION_REQUIREMENT_BYTES)
                .ok_or_else(|| invalid("Selected scalar dependency paths exceed their bound"))?;
            Ok(PartitionObjectRequirement { base: None, path, expected_bytes })
        }).collect::<Result<Vec<_>>>()?;
        self.manifest_object.verify().await?;
        Ok(ScalarIndexPlan {
            segment_uuid: segment.uuid, segment_name: segment.name.clone(), field_name: field.name.clone(),
            segment_address_domain: segment.results_are_row_addrs(), stable, fragments, rows, objects, index_paths,
        })
    }

    /// Freeze the exact same manifest-only session after planning, using only
    /// the original selected members which belong to its existing joined task.
    /// No unrelated object callback may be opened before this plan is checked.
    pub(crate) fn hydrate_scalar_exact(self: Arc<Self>, task: &Arc<JoinedReadTask>,
        planned: &ScalarIndexPlan, selected: HashMap<(Option<u32>, Path), ExactObject>) -> Result<Arc<Self>> {
        if !self.objects.receipts.is_empty() || self.stable_rows.get().is_some()
            || selected.len() != planned.objects.len()
            || planned.objects.iter().any(|required| selected.get(&(required.base, required.path.clone()))
                .is_none_or(|receipt| receipt.location() != &required.path
                    || required.expected_bytes.is_some_and(|size| size != receipt.size())))
        {
            return Err(invalid("Exact scalar hydration differs from manifest-only selected dependencies"));
        }
        require_joined_read_sources(task, &self.manifest_object, selected.values())?;
        let mut session = Arc::try_unwrap(self)
            .map_err(|_| invalid("Original scalar planning session already has an execution owner"))?;
        session.objects.receipts = selected;
        Ok(Arc::new(session))
    }

    /// Actual query execution reuses the same official manifest requirements
    /// above. Only the original exact provider receipts can hydrate them.
    async fn open_indexed_i64(&self, manifest_sha256: [u8; 32], field_id: i32) -> Result<AcceptedScalarQuery> {
        let plan = self.plan_indexed_i64(manifest_sha256, field_id).await?;
        let mut objects = HashMap::with_capacity(plan.objects.len() + 1);
        objects.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        for requirement in &plan.objects {
            let receipt = self.objects.require(requirement.base, &requirement.path)?;
            if requirement.expected_bytes.is_some_and(|size| size != receipt.size()) {
                return Err(invalid("Selected scalar declaration differs from its original exact receipt"));
            }
            if plan.index_paths.contains(&requirement.path) {
                // Index metadata is not an authority for a new observation.
                // Check the exact original version supplied by its owner.
                receipt.verify().await?;
            }
            objects.insert(requirement.path.clone(), receipt.clone());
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
            index_paths: plan.index_paths,
            field_name: plan.field_name,
            segment_name: plan.segment_name,
            segment_uuid: plan.segment_uuid,
            fragments: plan.fragments,
            rows: plan.rows, stable: plan.stable, segment_address_domain: plan.segment_address_domain,
        })
    }

    async fn original_scalar_population(&self, scope: &AcceptedScalarQuery) -> Result<(Vec<u64>, Vec<u64>)> {
        // Enumerate only the already bounded accepted physical population,
        // not an arbitrary/full-fragment bitmap supplied by the index. Use the
        // official row-domain conversion and independently match the accepted
        // row-lineage owner before comparing a stable row-ID domain result.
        let mut population = Vec::with_capacity(scope.rows as usize);
        for &(fragment, rows) in &scope.fragments {
            for offset in 0..rows {
                population.push((u64::from(fragment) << 32) | offset);
            }
        }
        let row_ids = if scope.stable {
            let official = row_addrs_to_row_ids(&scope.dataset, population.iter().copied().map(Some)).await?;
            let exact = self.stable_scope().await?;
            if exact.visible_rows() != scope.rows || official.len() != population.len() {
                return Err(invalid("Stable index domain differs from the accepted physical population"));
            }
            official.into_iter().zip(&population).map(|(id, address)| {
                let id = id.ok_or_else(|| invalid("Official index row lacks a stable identity"))?;
                if u64::from(exact.resolve(id)?.address()) != *address {
                    return Err(invalid("Official index row differs from its accepted stable identity"));
                }
                Ok(id)
            }).collect::<Result<Vec<_>>>()?
        } else {
            population.clone()
        };
        Ok((population, row_ids))
    }

    /// Independent positive publication observation. Compare every original
    /// fixed-width value and its exact physical/row identity to the official
    /// single BTree search result, including nulls. The bounded population and
    /// same original joined read owner are retained across all distinct values.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn observe_scalar_i64_coverage(
        &self, manifest_sha256: [u8; 32], field_id: i32, expected_segment: uuid::Uuid,
    ) -> Result<u64> {
        let scope = self.open_indexed_i64(manifest_sha256, field_id).await?;
        if !scope.stable || !scope.segment_address_domain || scope.segment_uuid != expected_segment {
            return Err(invalid("Scalar observation requires its original stable full BTree"));
        }
        let index = scope.dataset.open_scalar_index(
            &scope.field_name, &scope.segment_uuid, &NoOpMetricsCollector,
        ).await?;
        if index.index_type() != IndexType::BTree || !index.results_are_row_addresses() {
            return Err(invalid("Scalar observation differs from the official BTree row domain"));
        }
        let (population, row_ids) = self.original_scalar_population(&scope).await?;
        let projection = select_schema(scope.dataset.manifest(), &[scope.field_name.as_str()])?;
        let batch = TakeBuilder::try_new_from_ids(Arc::new(scope.dataset.clone()),
            row_ids, projection.into())?.with_row_address(true).execute().await?;
        let addresses = batch.column_by_name(lance_core::ROW_ADDR)
            .and_then(|value| value.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| invalid("Scalar observation lacks original physical address evidence"))?;
        let values = batch.column_by_name(&scope.field_name)
            .and_then(|value| value.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| invalid("Scalar observation lacks its original typed field"))?;
        if batch.num_rows() != population.len() || addresses.null_count() != 0
            || addresses.values().as_ref() != population.as_slice()
            || batch.get_array_memory_size() > self.decoded_budget {
            return Err(invalid("Scalar observation differs from its complete bounded population"));
        }
        let mut groups = BTreeMap::<Option<i64>, Vec<u64>>::new();
        for (offset, address) in population.iter().enumerate() {
            let value = (!values.is_null(offset)).then(|| values.value(offset));
            groups.entry(value).or_default().push(*address);
        }
        let mut covered = 0u64;
        for (value, expected) in groups {
            let query = match value {
                Some(value) => SargableQuery::Equals(ScalarValue::Int64(Some(value))),
                None => SargableQuery::IsNull(),
            };
            let SearchResult::Exact(result) = index.search(&query, &NoOpMetricsCollector).await? else {
                return Err(invalid("Scalar observation did not return a complete exact result"));
            };
            if result.len() != Some(expected.len() as u64)
                || expected.iter().any(|address| !result.selected(*address)) {
                return Err(invalid("Official BTree coverage differs from original visible values"));
            }
            covered = covered.checked_add(expected.len() as u64)
                .ok_or_else(|| invalid("Scalar coverage count overflow"))?;
        }
        scope.require_index_consumption()?;
        if covered != scope.rows {
            return Err(invalid("Scalar candidate coverage differs from the original accepted population"));
        }
        Ok(covered)
    }

    /// Official exact named/UUID-scoped integer scalar count.
    pub(crate) async fn count_indexed_i64(
        &self,
        manifest_sha256: [u8; 32],
        field_id: i32,
        value: i64,
    ) -> Result<u64> {
        if self.manifest.uses_stable_row_ids() {
            // The stable count is the verified exact selected identity set,
            // not an unqualified remapping or physical-address shortcut.
            return Ok(self.indexed_i64_addresses(manifest_sha256, field_id, value).await?.addresses.len() as u64);
        }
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
        if scope.stable && (!matches!(index.index_type(), IndexType::BTree | IndexType::Bitmap)
            || index.results_are_row_addresses() != scope.segment_address_domain)
        {
            return Err(invalid("Stable scalar index lacks its qualified official row identity domain"));
        }
        let query = SargableQuery::Equals(ScalarValue::Int64(Some(value)));
        let SearchResult::Exact(selection) = index.search(&query, &NoOpMetricsCollector).await?
        else {
            return Err(invalid("Selected scalar query did not return an exact result"));
        };
        scope.require_index_consumption()?;
        let matches = selection.len()
            .filter(|count| *count <= scope.rows)
            .ok_or_else(|| invalid("Selected scalar result lacks a bounded exact cardinality"))?;
        let (population, row_ids) = self.original_scalar_population(&scope).await?;
        let mut addresses = Vec::with_capacity(matches as usize);
        let mut selected_ids = Vec::with_capacity(matches as usize);
        for (address, id) in population.into_iter().zip(row_ids) {
            let query_id = if scope.segment_address_domain { address } else { id };
            if selection.selected(query_id) {
                addresses.push(address);
                selected_ids.push(id);
            }
        }
        if addresses.len() as u64 != matches {
            return Err(invalid("Selected scalar result differs from accepted physical rows"));
        }
        let decoded_budget = if scope.stable {
            self.decoded_budget - scope.rows as usize * STABLE_IDENTITY_ROW_BYTES
        } else { self.decoded_budget };

        // Re-read the selected key values using the same exact SDK scope
        // before returning row addresses. The index is not an independent
        // data authority, even when its declared result is exact.
        if !addresses.is_empty() {
            let projection = select_schema(&self.manifest, &[scope.field_name.as_str()])?;
            let read_rows = MAX_INDEX_PAGE_SEGMENTS.min(decoded_budget / (2 * std::mem::size_of::<i64>() + 2));
            if read_rows == 0 {
                return Err(invalid("Selected scalar projection lacks a decoded byte budget"));
            }
            for (chunk, ids) in addresses.chunks(read_rows).zip(selected_ids.chunks(read_rows)) {
                let batch = TakeBuilder::try_new_from_ids(Arc::new(scope.dataset.clone()),
                    ids.to_vec(), projection.clone().into())?.with_row_address(true).execute().await?;
                let actual = batch.column_by_name(lance_core::ROW_ADDR)
                    .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                    .ok_or_else(|| invalid("Selected scalar key lacks its original physical address"))?;
                let values = batch.column_by_name(&scope.field_name)
                    .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
                    .ok_or_else(|| invalid("Selected scalar result lacks its integer projection"))?;
                if batch.num_rows() != chunk.len()
                    || batch.get_array_memory_size() > decoded_budget
                    || actual.null_count() != 0 || actual.values().as_ref() != chunk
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
            row_ids: selected_ids,
            scope,
            decoded_budget,
        })
    }
}
