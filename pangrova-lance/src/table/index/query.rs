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

/// Immutable manifest facts only. Physical coverage is not proof that the
/// SDK returns the correct visible values: the original independent observer
/// must still verify every admitted typed row and exact stored object.
struct IndexCoverageFacts {
    covered_rows: u64,
    uncovered_fragments: Vec<(u32, u64)>,
}

fn exact_index_coverage<'a>(
    fragments: &[(u32, u64)],
    segments: impl IntoIterator<Item = (uuid::Uuid, &'a roaring::RoaringBitmap)>,
) -> Result<IndexCoverageFacts> {
    let mut original = BTreeMap::new();
    for &(id, rows) in fragments {
        if original.insert(id, rows).is_some() {
            return Err(invalid("Index coverage repeats an original fragment"));
        }
    }
    if original.is_empty() || original.len() > MAX_QUERY_FRAGMENTS {
        return Err(invalid("Index coverage exceeds its bounded original fragment cohort"));
    }
    let mut segment_ids = HashSet::new();
    let mut covered = HashSet::new();
    let mut covered_rows = 0u64;
    for (segment, bitmap) in segments {
        if !segment_ids.insert(segment) || segment_ids.len() > MAX_QUERY_FRAGMENTS
            || bitmap.is_empty() || bitmap.len() > original.len() as u64 {
            return Err(invalid("Index coverage differs from an exact bounded segment cohort"));
        }
        for fragment in bitmap.iter() {
            let rows = original.get(&fragment)
                .ok_or_else(|| invalid("Index segment refers outside the original manifest"))?;
            if !covered.insert(fragment) {
                return Err(invalid("Index segments repeat an original fragment"));
            }
            covered_rows = covered_rows.checked_add(*rows)
                .ok_or_else(|| invalid("Index coverage physical row count overflow"))?;
        }
    }
    let uncovered_fragments = original.into_iter()
        .filter(|(id, _)| !covered.contains(id)).collect();
    Ok(IndexCoverageFacts { covered_rows, uncovered_fragments })
}

/// The independent observer takes a canonical sealed roster, not an arbitrary caller-supplied fanout.
#[cfg(any(test, feature = "official-candidate"))]
fn require_scalar_observation_roster(segments: &[uuid::Uuid]) -> Result<usize> {
    if segments.is_empty() || segments.len() > MAX_QUERY_FRAGMENTS
        || segments.iter().any(uuid::Uuid::is_nil)
        || segments.windows(2).any(|pair| pair[0].as_bytes() >= pair[1].as_bytes())
    {
        return Err(invalid("Scalar observation lacks a canonical exact contributor roster"));
    }
    Ok(segments.len())
}

/// Exact row selection for one bounded physical contributor. The segment's
/// immutable coverage, not a returned ID, determines which rows it may select.
struct ScalarSegmentSelection<'a, F> {
    fragments: &'a roaring::RoaringBitmap,
    address_domain: bool,
    matches: u64,
    selected: F,
}

fn collect_exact_scalar_matches<F: Fn(u64) -> bool>(
    population: Vec<u64>,
    row_ids: Vec<u64>,
    segments: &[ScalarSegmentSelection<'_, F>],
) -> Result<(Vec<u64>, Vec<u64>)> {
    collect_scalar_matches_with_residual(population, row_ids, segments, None)
}

/// Exact residual evidence comes from a filtered read of only these original uncovered fragments.
/// Physical addresses cannot be borrowed from an indexed contributor or a different snapshot.
struct ScalarResidualSelection<'a> {
    fragments: &'a roaring::RoaringBitmap,
    addresses: HashSet<u64>,
}

fn collect_scalar_matches_with_residual<F: Fn(u64) -> bool>(
    population: Vec<u64>,
    row_ids: Vec<u64>,
    segments: &[ScalarSegmentSelection<'_, F>],
    mut residual: Option<ScalarResidualSelection<'_>>,
) -> Result<(Vec<u64>, Vec<u64>)> {
    if population.len() != row_ids.len() || population.len() > MAX_QUERY_ROWS as usize
        || segments.is_empty() || segments.len() > MAX_QUERY_FRAGMENTS
    {
        return Err(invalid("Selected scalar population or contributor count exceeds its exact scope"));
    }
    let mut by_fragment = HashMap::new();
    let mut expected = 0usize;
    for (ordinal, segment) in segments.iter().enumerate() {
        if segment.fragments.is_empty() || segment.fragments.len() > MAX_QUERY_FRAGMENTS as u64 {
            return Err(invalid("Selected scalar contributor has invalid fragment coverage"));
        }
        for fragment in segment.fragments.iter() {
            if by_fragment.insert(fragment, ordinal).is_some() || by_fragment.len() > MAX_QUERY_FRAGMENTS {
                return Err(invalid("Selected scalar contributors do not have disjoint bounded coverage"));
            }
        }
        expected = expected.checked_add(usize::try_from(segment.matches)
            .map_err(|_| invalid("Selected scalar contributor cardinality exceeds its exact scope"))?)
            .filter(|count| *count <= population.len())
            .ok_or_else(|| invalid("Selected scalar cardinality exceeds its bounded population"))?;
    }

    if let Some(scan) = &residual {
        if scan.fragments.is_empty()
            || scan.fragments.iter().any(|id| by_fragment.contains_key(&id))
            || by_fragment.len() as u64 + scan.fragments.len() > MAX_QUERY_FRAGMENTS as u64
        {
            return Err(invalid("Selected scalar residual overlaps its original indexed coverage"));
        }
        expected = expected.checked_add(scan.addresses.len()).filter(|count| *count <= population.len())
            .ok_or_else(|| invalid("Selected scalar residual exceeds its bounded population"))?;
    }
    let mut remaining = segments.iter().map(|segment| segment.matches).collect::<Vec<_>>();
    let mut addresses = Vec::with_capacity(expected);
    let mut selected_ids = Vec::with_capacity(expected);
    for (address, id) in population.into_iter().zip(row_ids) {
        let fragment = (address >> 32) as u32;
        let matched = if let Some(ordinal) = by_fragment.get(&fragment).copied() {
            let segment = &segments[ordinal];
            let query_id = if segment.address_domain { address } else { id };
            if (segment.selected)(query_id) {
                remaining[ordinal] = remaining[ordinal].checked_sub(1)
                    .ok_or_else(|| invalid("Selected scalar contributor exceeds its exact cardinality"))?;
                true
            } else {
                false
            }
        } else if let Some(scan) = residual.as_mut().filter(|scan| scan.fragments.contains(fragment)) {
            scan.addresses.remove(&address)
        } else {
            return Err(invalid("Selected scalar population lacks its exact contributor"));
        };
        if matched {
            addresses.push(address);
            selected_ids.push(id);
        }
    }
    if remaining.iter().any(|count| *count != 0)
        || residual.is_some_and(|scan| !scan.addresses.is_empty())
    {
        return Err(invalid("Selected scalar result differs from its accepted contributor population"));
    }
    Ok((addresses, selected_ids))
}

#[cfg(test)]
mod coverage_tests {
    use super::*;
    use roaring::RoaringBitmap;

    #[test]
    fn reports_original_fragment_rows_for_disjoint_and_uncovered_segments() {
        // A complete historical segment and its independent append segment
        // describe exact, non-contiguous immutable fragment IDs.  The next
        // original fragment is intentionally not indexed yet.
        let original = [(19, 3), (4, 9), (38, 7), (7, 5)];
        let first = RoaringBitmap::from_iter([4, 7]);
        let second = RoaringBitmap::from_iter([19]);
        let third = RoaringBitmap::from_iter([38]);
        let a = uuid::Uuid::from_u128(1);
        let b = uuid::Uuid::from_u128(2);
        let c = uuid::Uuid::from_u128(3);
        let partial = exact_index_coverage(&original, [(a, &first), (b, &second)]).unwrap();
        assert_eq!(partial.covered_rows, 17);
        assert_eq!(partial.uncovered_fragments, vec![(38, 7)]);
        let complete = exact_index_coverage(&original, [(a, &first), (b, &second), (c, &third)]).unwrap();
        assert_eq!(complete.covered_rows, 24);
        assert!(complete.uncovered_fragments.is_empty());
    }

    #[test]
    fn joins_contributors_in_physical_order_with_independent_row_domains() {
        let first = RoaringBitmap::from_iter([4]);
        let second = RoaringBitmap::from_iter([19]);
        let a = 4u64 << 32;
        let b = 19u64 << 32;
        let physical: &dyn Fn(u64) -> bool = &|id| id == a;
        let stable: &dyn Fn(u64) -> bool = &|id| id == 140;
        let (addresses, ids) = collect_exact_scalar_matches(vec![b, a], vec![140, 240], &[
            ScalarSegmentSelection { fragments: &first, address_domain: true,
                matches: 1, selected: physical },
            ScalarSegmentSelection { fragments: &second, address_domain: false,
                matches: 1, selected: stable },
        ]).unwrap();
        assert_eq!(addresses, vec![b, a]);
        assert_eq!(ids, vec![140, 240]);
    }

    #[test]
    fn residual_requires_population_budget_and_one_complete_page_row() {
        let reserve = 2 * RESIDUAL_ROW_RESERVATION;
        assert!(residual_page_budget(2, reserve).is_err());
        assert!(residual_page_budget(2, reserve + SCALAR_PAGE_ROW_BYTES - 1).is_err());
        assert_eq!(residual_page_budget(2, reserve + SCALAR_PAGE_ROW_BYTES).unwrap(), SCALAR_PAGE_ROW_BYTES);
        assert!(residual_page_budget(usize::MAX, usize::MAX).is_err());
    }

    #[test]
    fn merges_exact_residual_rows_without_accepting_indexed_or_foreign_addresses() {
        let indexed = RoaringBitmap::from_iter([4]);
        let uncovered = RoaringBitmap::from_iter([19]);
        let a = 4u64 << 32;
        let b = 19u64 << 32;
        let indexed_match = |id| id == a;
        let contributors = [ScalarSegmentSelection { fragments: &indexed, address_domain: true,
            matches: 1, selected: indexed_match }];
        let selected = ScalarResidualSelection { fragments: &uncovered, addresses: HashSet::from([b]) };
        assert_eq!(collect_scalar_matches_with_residual(vec![b, a, b + 1], vec![140, 240, 300],
            &contributors, Some(selected)).unwrap(), (vec![b, a], vec![140, 240]));
        for bad in [a, b + 2, 50u64 << 32] {
            let selected = ScalarResidualSelection { fragments: &uncovered, addresses: HashSet::from([bad]) };
            assert!(collect_scalar_matches_with_residual(vec![b, a], vec![140, 240], &contributors,
                Some(selected)).is_err());
        }
        let overlapping = ScalarResidualSelection { fragments: &indexed, addresses: HashSet::new() };
        assert!(collect_scalar_matches_with_residual(vec![a], vec![240], &contributors,
            Some(overlapping)).is_err());
    }

    #[test]
    fn never_uses_another_contributors_row_to_satisfy_a_segment() {
        let first = RoaringBitmap::from_iter([4]);
        let second = RoaringBitmap::from_iter([19]);
        let a = 4u64 << 32;
        let b = 19u64 << 32;
        let physical: &dyn Fn(u64) -> bool = &|id| id == b;
        let stable: &dyn Fn(u64) -> bool = &|id| id == 240;
        let result = collect_exact_scalar_matches(vec![a, b], vec![240, 140], &[
            ScalarSegmentSelection { fragments: &first, address_domain: true,
                matches: 1, selected: physical },
            ScalarSegmentSelection { fragments: &second, address_domain: false,
                matches: 1, selected: stable },
        ]);
        assert!(result.is_err());
    }
}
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
    scope: AcceptedIndexQuery,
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

/// Distinct official search contract. These are format-level semantics, not
/// an admission/qualification token and never an alias for a scalar predicate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OfficialSearchKind {
    IvfFlatL2 { dimensions: i32 },
    Utf8Bm25SimpleEnglishV15,
}

#[derive(Clone, Copy)]
enum IndexCohort {
    ScalarI64,
    Search(OfficialSearchKind),
}

#[derive(Clone, Copy)]
enum ScalarCoverage {
    Complete,
    ExactResidual,
}

impl ScalarCoverage {
    fn allows_residual(self) -> bool {
        match self {
            Self::Complete => false,
            Self::ExactResidual => true,
        }
    }
}

const RESIDUAL_ROW_RESERVATION: usize = 64;
const SCALAR_PAGE_ROW_BYTES: usize = 2 * std::mem::size_of::<i64>() + 2;

fn residual_page_budget(expected: usize, decoded_budget: usize) -> Result<usize> {
    expected.checked_mul(RESIDUAL_ROW_RESERVATION)
        .and_then(|bytes| decoded_budget.checked_sub(bytes))
        .filter(|page_budget| *page_budget >= SCALAR_PAGE_ROW_BYTES)
        .ok_or_else(|| invalid("Uncovered scalar population exceeds its decoded budget"))
}

struct ExactIndexContributor {
    uuid: uuid::Uuid,
    address_domain: bool,
    fragments: roaring::RoaringBitmap,
    rows: u64,
    paths: Vec<Path>,
}

/// Digest of the SDK's actual typed index details. The external contract
/// carries only this stable frame, never SDK-owned protobuf types.
pub(crate) fn official_index_details_sha256(index: &IndexMetadata) -> Result<[u8; 32]> {
    let details = index.index_details.as_ref()
        .ok_or_else(|| invalid("Official index lacks typed metadata"))?;
    let mut hash = Sha256::new();
    for frame in [b"pangrova-lance-official-index-details-v1".as_slice(),
        details.type_url.as_bytes(), details.value.as_slice()] {
        let bytes = u32::try_from(frame.len())
            .map_err(|_| invalid("Official index metadata frame exceeds its bound"))?;
        hash.update(bytes.to_be_bytes());
        hash.update(frame);
    }
    Ok(hash.finalize().into())
}

impl OfficialSearchKind {
    pub(super) fn require_field(self, field: &arrow_schema::Field) -> Result<()> {
        let supported = match self {
            Self::IvfFlatL2 { dimensions } => dimensions > 0 && dimensions <= 4096
                && matches!(field.data_type(), DataType::FixedSizeList(item, actual)
                    if *actual == dimensions && item.data_type() == &DataType::Float32),
            Self::Utf8Bm25SimpleEnglishV15 => field.data_type() == &DataType::Utf8
                && field.metadata().is_empty(),
        };
        if !supported {
            return Err(invalid("Official search field differs from its original typed index specification"));
        }
        Ok(())
    }

    pub(super) fn bm25_params() -> lance_index::scalar::InvertedIndexParams {
        // This intentionally names one pinned SDK analyzer profile. No
        // user-defined tokenizer, dynamic implementation, or fuzzy option
        // is part of this first exact row-granularity cohort.
        lance_index::scalar::InvertedIndexParams::default()
    }

    pub(super) fn require_metadata(self, segment: &IndexMetadata) -> Result<()> {
        use lance_index::pb::{VectorIndexDetails, VectorMetricType, vector_index_details::Compression};
        use lance_index::pbold::InvertedIndexDetails;
        if segment.results_are_row_addrs() || segment.clustering_id.is_some() {
            return Err(invalid("Official search index must retain its stable row-ID domain"));
        }
        let details = segment.index_details.as_ref()
            .ok_or_else(|| invalid("Official search segment has no typed index metadata"))?;
        match self {
            Self::IvfFlatL2 { .. } => {
                let metadata = details.to_msg::<VectorIndexDetails>()
                    .map_err(|error| invalid(error.to_string()))?;
                if metadata.metric_type != VectorMetricType::L2 as i32
                    || metadata.hnsw_index_config.is_some()
                    || !matches!(metadata.compression, Some(Compression::Flat(_)))
                {
                    return Err(invalid("Official vector segment is not the admitted IVF_FLAT L2 kind"));
                }
            }
            Self::Utf8Bm25SimpleEnglishV15 => {
                let actual = details.to_msg::<InvertedIndexDetails>()
                    .map_err(|error| invalid(error.to_string()))?;
                let expected = InvertedIndexDetails::try_from(&Self::bm25_params())?;
                if actual != expected {
                    return Err(invalid("Official BM25 segment differs from its pinned tokenizer and document profile"));
                }
            }
        }
        Ok(())
    }
}

/// A request enters this type only after its original private query owner
/// validates the immutable snapshot, member receipts and operation profile.
pub(crate) enum OfficialSearchQuery {
    VectorL2 { values: Vec<f32>, k: usize },
    Bm25Match { text: String, limit: usize },
}

pub(crate) struct OfficialSearchResult {
    pub(crate) segment_uuid: uuid::Uuid,
    pub(crate) batch: RecordBatch,
}

impl OfficialSearchKind {
    fn require_values(self, array: &dyn Array) -> Result<()> {
        if array.null_count() != 0 {
            return Err(invalid("First complete official search cohort requires non-null field values"));
        }
        match self {
            Self::IvfFlatL2 { dimensions } => {
                let vectors = array.as_any().downcast_ref::<arrow_array::FixedSizeListArray>()
                    .ok_or_else(|| invalid("Official vector field is not fixed-size"))?;
                if vectors.value_length() != dimensions {
                    return Err(invalid("Official vector dimension changed within the accepted source"));
                }
                for row in 0..vectors.len() {
                    let value = vectors.value(row);
                    let vector = value.as_any().downcast_ref::<arrow_array::Float32Array>()
                        .ok_or_else(|| invalid("Official vector field is not F32"))?;
                    if vector.null_count() != 0 || vector.values().iter().any(|value| !value.is_finite()) {
                        return Err(invalid("Official vector field contains a non-finite or null coordinate"));
                    }
                }
            }
            Self::Utf8Bm25SimpleEnglishV15 => {
                if array.as_any().downcast_ref::<arrow_array::StringArray>().is_none() {
                    return Err(invalid("Official full-text cohort requires plain UTF8 rows"));
                }
            }
        }
        Ok(())
    }
}

impl OfficialSearchQuery {
    fn require_kind(&self, kind: OfficialSearchKind, rows: u64) -> Result<usize> {
        let hits = match (self, kind) {
            (Self::VectorL2 { values, k }, OfficialSearchKind::IvfFlatL2 { dimensions })
                if values.len() == dimensions as usize && values.iter().all(|value| value.is_finite()) => *k,
            (Self::Bm25Match { text, limit }, OfficialSearchKind::Utf8Bm25SimpleEnglishV15)
                if !text.trim().is_empty() && text.len() <= 8192 => *limit,
            _ => return Err(invalid("Official search operation differs from its original typed index kind")),
        };
        if hits == 0 || hits > rows as usize {
            return Err(invalid("Official search top-k/limit exceeds its bounded accepted population"));
        }
        Ok(hits)
    }
}

/// Scope retained from the original manifest-only plan, not reconstructed
/// from the caller's hydrated object list.
#[derive(Clone, PartialEq, Eq)]
struct IndexPlanScope {
    manifest_sha256: [u8; 32],
    version: u64,
    membership: String,
    manifest_path: Path,
    budget: (u64, u64, usize),
}

impl IndexPlanScope {
    fn require_current(&self, current: &Self) -> Result<()> {
        if self != current {
            return Err(invalid("Index plan differs from its original snapshot and read reservation"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod index_plan_scope_tests {
    use super::*;

    #[test]
    fn retains_only_the_original_snapshot_path_membership_and_budget() {
        let scope = IndexPlanScope { manifest_sha256: [7; 32], version: 9,
            membership: "original".into(), manifest_path: Path::from("table/_versions/a.manifest"),
            budget: (4096, 4096, 8192) };
        assert!(scope.require_current(&scope.clone()).is_ok());
        for different in [
            IndexPlanScope { manifest_sha256: [8; 32], ..scope.clone() },
            IndexPlanScope { version: 10, ..scope.clone() },
            IndexPlanScope { membership: "another".into(), ..scope.clone() },
            IndexPlanScope { manifest_path: Path::from("another/_versions/a.manifest"), ..scope.clone() },
            IndexPlanScope { budget: (4095, 4096, 8192), ..scope.clone() },
        ] {
            assert!(scope.require_current(&different).is_err());
        }
    }
}

pub(crate) struct ExactIndexPlan {
    scope: IndexPlanScope,
    cohort: IndexCohort,
    pub(crate) segment_uuid: uuid::Uuid,
    pub(crate) rows: u64,
    pub(crate) objects: Vec<PartitionObjectRequirement>,
    segment_name: String,
    pub(crate) field_name: String,
    pub(crate) index_details_sha256: Option<[u8; 32]>,
    segment_address_domain: bool,
    contributors: Vec<ExactIndexContributor>,
    stable: bool,
    fragments: Vec<(u32, u64)>,
    index_paths: Vec<Path>,
    uncovered_fragments: Vec<(u32, u64)>,
}

pub(crate) type ScalarIndexPlan = ExactIndexPlan;

impl ExactIndexPlan {
    pub(crate) fn scalar_contributor_uuids(&self) -> impl ExactSizeIterator<Item = &[u8; 16]> {
        self.contributors.iter().map(|contributor| contributor.uuid.as_bytes())
    }

    pub(crate) fn residual_coverage_sha256(&self) -> Option<[u8; 32]> {
        if self.uncovered_fragments.is_empty() {
            return None;
        }
        Some(residual_coverage_commitment(self.scope.manifest_sha256, self.rows,
            &self.contributors.iter().map(|contributor| contributor.uuid).collect::<Vec<_>>(),
            &self.uncovered_fragments))
    }
}

/// Canonical frame shared by selected-read planning and independent publication readback.
pub(crate) fn residual_coverage_commitment(manifest: [u8; 32], rows: u64, indexed: &[uuid::Uuid],
    uncovered: &[(u32, u64)]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"pangrova-lance-scalar-exact-residual-v1");
    hash.update(manifest);
    hash.update(rows.to_be_bytes());
    let mut ordered = indexed.to_vec();
    ordered.sort_unstable();
    hash.update((ordered.len() as u64).to_be_bytes());
    for uuid in ordered {
        hash.update(uuid.as_bytes());
    }
    hash.update((uncovered.len() as u64).to_be_bytes());
    for (fragment, count) in uncovered {
        hash.update(fragment.to_be_bytes());
        hash.update(count.to_be_bytes());
    }
    hash.finalize().into()
}

/// Carries the exact manifest-derived scalar proposal through the physical
/// receipt admission and into SDK execution. No second inventory selection.
pub(crate) struct HydratedScalarIndex {
    session: Arc<SnapshotReadSession>,
    plan: ScalarIndexPlan,
}

impl HydratedScalarIndex {
    pub(crate) async fn indexed_i64_addresses(self, value: i64) -> Result<IndexedRowAddresses> {
        let manifest_sha256 = self.plan.scope.manifest_sha256;
        let scope = self.session.open_planned_index(self.plan).await?;
        self.session.collect_indexed_i64_addresses(manifest_sha256, scope, value).await
    }
}

struct AcceptedIndexQuery {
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
    contributors: Vec<ExactIndexContributor>,
    uncovered_fragments: Vec<(u32, u64)>,
}

impl AcceptedIndexQuery {
    fn require_contributor_consumption(&self, contributor: &ExactIndexContributor) -> Result<()> {
        for path in &contributor.paths {
            if self.owner.read_selected_bytes(path)? {
                return Ok(());
            }
        }
        Err(invalid("Selected scalar contributor did not consume its exact index bytes"))
    }

    fn require_index_consumption(&self) -> Result<()> {
        for path in &self.index_paths {
            if self.owner.read_selected_bytes(path)? {
                return Ok(());
            }
        }
        Err(invalid("Selected scalar query did not consume its exact index bytes"))
    }
}

/// A typed roster is selected by one original field and logical index name.
struct ManifestIndexContributors<'a> {
    field_id: i32,
    limit: usize,
    selected: BTreeMap<uuid::Uuid, (usize, &'a IndexMetadata)>,
}

impl<'a> ManifestIndexContributors<'a> {
    fn new(field_id: i32, limit: usize) -> Result<Self> {
        if limit == 0 || limit > MAX_QUERY_FRAGMENTS {
            return Err(invalid("Selected index contributor limit exceeds the original scope"));
        }
        Ok(Self { field_id, limit, selected: BTreeMap::new() })
    }

    fn observe(&mut self, ordinal: usize, segment: &'a IndexMetadata) -> Result<()> {
        if !segment.fields.contains(&self.field_id) {
            return Ok(());
        }
        if segment.fields.as_slice() != [self.field_id] || !segment.covering_fields.is_empty()
            || self.selected.len() >= self.limit
            || self.selected.first_key_value().is_some_and(|(_, (_, first))| first.name != segment.name)
        {
            return Err(invalid("Selected field does not have one unambiguous logical index within its contributor limit"));
        }
        if self.selected.contains_key(&segment.uuid) {
            return Err(invalid("Selected logical index repeats its physical contributor"));
        }
        self.selected.insert(segment.uuid, (ordinal, segment));
        Ok(())
    }

    fn logical_name(&self) -> Result<&'a str> {
        self.selected.first_key_value().map(|(_, (_, first))| first.name.as_str())
            .ok_or_else(|| invalid("Selected field has no exact logical index"))
    }

    fn require_unaliased(&self, ordinal: usize, segment: &IndexMetadata, logical_name: &str) -> Result<()> {
        if let Some((picked, _)) = self.selected.get(&segment.uuid) {
            if *picked != ordinal {
                return Err(invalid("Selected logical index has an aliased physical contributor"));
            }
        } else if segment.name == logical_name {
            return Err(invalid("Selected logical index has an unrelated field contributor"));
        }
        Ok(())
    }

    fn into_canonical_order(self) -> Vec<&'a IndexMetadata> {
        self.selected.into_values().map(|(_, segment)| segment).collect()
    }
}

#[cfg(test)]
mod contributor_roster_tests {
    use super::*;

    fn metadata(id: u128, field: i32, name: &str) -> IndexMetadata {
        IndexMetadata {
            uuid: uuid::Uuid::from_u128(id), fields: vec![field], covering_fields: Vec::new(),
            name: name.to_owned(), dataset_version: 1, fragment_bitmap: None, index_details: None,
            index_version: 0, created_at: None, base_id: None, files: None, clustering_id: None,
            metadata: HashMap::new(),
        }
    }

    #[test]
    fn retains_same_logical_contributors_in_uuid_order() {
        let first = metadata(3, 7, "key_index");
        let second = metadata(1, 7, "key_index");
        let other = metadata(2, 9, "other_index");
        let mut chosen = ManifestIndexContributors::new(7, 2).unwrap();
        chosen.observe(0, &first).unwrap();
        chosen.observe(1, &other).unwrap();
        chosen.observe(2, &second).unwrap();
        let name = chosen.logical_name().unwrap();
        for (ordinal, segment) in [&first, &other, &second].into_iter().enumerate() {
            chosen.require_unaliased(ordinal, segment, name).unwrap();
        }
        assert_eq!(chosen.into_canonical_order(), vec![&second, &first]);
    }

    #[test]
    fn leaves_unrelated_field_and_independent_index_outside_the_roster() {
        let selected = metadata(1, 7, "key_index");
        let other = metadata(2, 7, "alternate_index");
        let same_name = metadata(3, 8, "key_index");
        let same_uuid = metadata(1, 8, "other_index");
        let mut roster = ManifestIndexContributors::new(7, 2).unwrap();
        roster.observe(0, &selected).unwrap();
        assert!(roster.observe(1, &other).is_err());
        assert!(roster.observe(1, &selected).is_err());
        let name = roster.logical_name().unwrap();
        assert!(roster.require_unaliased(1, &same_name, name).is_err());
        assert!(roster.require_unaliased(1, &same_uuid, name).is_err());
    }

    #[test]
    fn accepts_three_distinct_observed_segments_only_in_canonical_order() {
        let roster = [1, 3, 6].map(uuid::Uuid::from_u128);
        assert_eq!(require_scalar_observation_roster(&roster).unwrap(), 3);
        assert!(require_scalar_observation_roster(&[]).is_err());
        assert!(require_scalar_observation_roster(&[roster[0], roster[0]]).is_err());
        assert!(require_scalar_observation_roster(&[roster[1], roster[0], roster[2]]).is_err());
        assert!(require_scalar_observation_roster(&[uuid::Uuid::nil(), roster[0]]).is_err());
        let oversized = (1..=MAX_QUERY_FRAGMENTS + 1)
            .map(|id| uuid::Uuid::from_u128(id as u128)).collect::<Vec<_>>();
        assert!(require_scalar_observation_roster(&oversized).is_err());
    }

    #[test]
    fn existing_single_contributor_contract_stays_closed_to_multiple() {
        let first = metadata(3, 7, "key_index");
        let second = metadata(1, 7, "key_index");
        let mut roster = ManifestIndexContributors::new(7, 1).unwrap();
        roster.observe(0, &first).unwrap();
        assert!(roster.observe(1, &second).is_err());
    }
}

#[cfg(all(test, feature = "qualification"))]
pub(super) mod exact_multi_scalar_sdk_tests {
    use super::*;
    use arrow_array::RecordBatchIterator;
    use lance::{dataset::WriteParams, index::DatasetIndexExt};
    use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
    use lance_table::io::commit::write_manifest_file_to_path;
    use object_store::{local::LocalFileSystem, ObjectStore};

    struct OwnedFixture(std::path::PathBuf);

    impl Drop for OwnedFixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    pub(crate) fn exact_scalar_plan_and_sdk_consume_two_and_three_original_contributors() {
        exercise_official_contributors(3, false);
        exercise_official_contributors(2, false);
        exercise_official_contributors(3, true);
    }

    fn exercise_official_contributors(fragment_count: usize, exact_residual: bool) {
        let segment_count = fragment_count - exact_residual as usize;
        let directory = OwnedFixture(std::env::temp_dir().join(format!("pangrova-scalar-{}", uuid::Uuid::new_v4())));
        std::fs::create_dir(&directory.0).unwrap();
        let (version, field_id, schema_sha, manifest_bytes, files, roster) =
            tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
            let schema = Arc::new(Schema::new(vec![
                Field::new("key", DataType::Int64, true),
                Field::new("payload", DataType::Int64, false),
            ]));
            let first = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from(vec![Some(7), None])), Arc::new(Int64Array::from(vec![10, 11])),
            ]).unwrap();
            let second = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from(vec![7, 2])), Arc::new(Int64Array::from(vec![20, 21])),
            ]).unwrap();
            let mut batches = vec![Ok(first), Ok(second)];
            if fragment_count == 3 {
                let third = RecordBatch::try_new(schema.clone(), vec![
                    Arc::new(Int64Array::from(vec![Some(7), None])),
                    Arc::new(Int64Array::from(vec![30, 31])),
                ]).unwrap();
                batches.push(Ok(third));
            }
            let reader = RecordBatchIterator::new(batches, schema.clone());
            let mut dataset = Dataset::write(reader, directory.0.to_str().unwrap(), Some(WriteParams {
                max_rows_per_file: 2, max_rows_per_group: 2, enable_stable_row_ids: true, ..Default::default()
            })).await.unwrap();
            let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
            let fragments = dataset.get_fragments();
            assert_eq!(fragments.len(), fragment_count);
            #[cfg(feature = "official-candidate")]
            {
                use object_store::ObjectStoreExt;
                let mut original = dataset.manifest().clone();
                original.activate_non_reusable_field_ids();
                original.writer_feature_flags |= lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;
                let source_intent = "d".repeat(64);
                original.tag = Some(source_intent.clone());
                let root = Path::from_absolute_path(&directory.0).unwrap();
                let path = root.clone().join("_pangrova").join("prepared")
                    .join(format!("{source_intent}.manifest"));
                let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
                let sdk = crate::storage::sdk::scoped_lance_store(store.clone());
                write_manifest_file_to_path(&sdk, &mut original, None, &path, None).await.unwrap();
                let observed = crate::table::control_metadata::observe(store.as_ref(), &path, None).await.unwrap();
                let manifest = ExactObject::new(store.clone(), observed, METADATA_BUDGET as usize).unwrap();
                let manifest_sha256: [u8; 32] = Sha256::digest(
                    store.get(&path).await.unwrap().bytes().await.unwrap()).into();
                let mut objects = HashMap::new();
                for file in original.fragments.iter().flat_map(|fragment| &fragment.files) {
                    assert!(file.base_id.is_none());
                    let path = Path::from_iter(root.clone().join("data").parts().chain(
                        Path::parse(&file.path).unwrap().parts()));
                    let observed = crate::table::control_metadata::observe(store.as_ref(), &path, None).await.unwrap();
                    objects.insert((None, path),
                        ExactObject::new(store.clone(), observed, METADATA_BUDGET as usize).unwrap());
                }
                let source = SnapshotReadSession::open(SnapshotReadInput {
                    membership: ReadMembership::CatalogV1 { id: source_intent,
                        schema_sha256: legacy_digest(&Schema::from(&original.schema)).unwrap() },
                    version: original.version, manifest_sha256, manifest, dataset_root: root,
                    bases: HashMap::new(), objects,
                }, MAX_QUERY_ROWS, METADATA_BUDGET, MAX_DECODED_BYTES).await.unwrap();
                super::super::scalar_index_build::exercise_sdk_allocated_fragment_stages(
                    &source, &directory.0, (fragment_count * 2) as u64).await;

            }
            if fragment_count == 3 {
                // The pinned SDK owns physical UUIDs for real fragment-scoped BTree builds.
                // A future publisher must bind actual returned metadata, not invent those IDs.
                let supplied = uuid::Uuid::new_v4();
                let error = dataset.create_index_builder(&["key"], IndexType::BTree, &params)
                    .name("key_index".into()).fragments(vec![fragments[0].id() as u32])
                    .index_uuid(supplied).execute_uncommitted().await.err().unwrap();
                assert!(error.to_string().contains("index_uuid"));
            }
            let mut segments = Vec::new();
            for fragment in fragments.iter().take(segment_count) {
                segments.push(dataset.create_index_builder(&["key"], IndexType::BTree, &params)
                    .name("key_index".into()).fragments(vec![fragment.id() as u32])
                    .execute_uncommitted().await.unwrap());
            }
            #[cfg(feature = "official-candidate")]
            if !exact_residual {
                super::super::scalar_index_build::exercise_frozen_scalar_roster(
                    dataset.manifest(), &segments, (segment_count * 2) as u64).await;
            }
            dataset.commit_existing_index_segments("key_index", "key", segments).await.unwrap();
            let segments = dataset.load_indices_by_name("key_index").await.unwrap();
            assert_eq!(segments.len(), segment_count);
            let field_id = segments[0].fields[0];
            let mut roster = segments.iter().map(|item| item.uuid.as_bytes().to_vec()).collect::<Vec<_>>();
            roster.sort_unstable();
            let root = Path::from_absolute_path(&directory.0).unwrap();
            let membership = "a".repeat(64);
            let mut manifest = dataset.manifest().clone();
            manifest.tag = Some(membership.clone());
            let relative = format!("_pangrova/prepared/{membership}.manifest");
            let absolute = directory.0.join(&relative);
            std::fs::create_dir_all(absolute.parent().unwrap()).unwrap();
            let manifest_path = Path::from_absolute_path(&absolute).unwrap();
            write_manifest_file_to_path(&LanceStore::local(), &mut manifest,
                Some(segments.clone()), &manifest_path, None).await.unwrap();
            let manifest_bytes: Arc<[u8]> = std::fs::read(&absolute).unwrap().into();
            let digest: [u8; 32] = Sha256::digest(&manifest_bytes).into();
            let schema_sha = legacy_digest(&Schema::from(&manifest.schema)).unwrap();
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let observed = crate::table::control_metadata::observe(store.as_ref(), &manifest_path, None).await.unwrap();
            let exact = ExactObject::new(store.clone(), observed, METADATA_BUDGET as usize).unwrap();
            let mut session = SnapshotReadSession::open(SnapshotReadInput {
                membership: ReadMembership::CatalogV1 { id: membership, schema_sha256: schema_sha },
                version: manifest.version, manifest_sha256: digest, manifest: exact, dataset_root: root,
                bases: HashMap::new(), objects: HashMap::new(),
            }, MAX_QUERY_ROWS, METADATA_BUDGET, MAX_DECODED_BYTES).await.unwrap();
            assert!(session.plan_indexed_i64(digest, field_id).await.is_err());
            if fragment_count == 3 {
                assert!(session.plan_scalar_contributors(digest, field_id, 2).await.is_err());
            }
            let plan = if exact_residual {
                assert!(session.plan_scalar_contributors(digest, field_id, segment_count).await.is_err());
                session.plan_scalar_exact_residual(digest, field_id).await.unwrap()
            } else {
                session.plan_scalar_contributors(digest, field_id, segment_count).await.unwrap()
            };
            assert_eq!(plan.uncovered_fragments.len(), exact_residual as usize);
            assert_eq!(plan.rows, (fragment_count * 2) as u64);
            assert_eq!(plan.contributors.iter().map(|item| item.rows).collect::<Vec<_>>(), vec![2; segment_count]);
            let mut objects = HashMap::new();
            let files = plan.objects.iter().map(|required| {
                let relative = required.path.as_ref().strip_prefix(session.objects.root(None).unwrap().as_ref())
                    .and_then(|suffix| suffix.strip_prefix('/')).unwrap();
                (relative.to_owned(), Arc::<[u8]>::from(std::fs::read(directory.0.join(relative)).unwrap()))
            }).collect::<BTreeMap<_, _>>();
            for required in &plan.objects {
                let observed = crate::table::control_metadata::observe(store.as_ref(), &required.path, None).await.unwrap();
                let exact = ExactObject::new(store.clone(), observed, METADATA_BUDGET as usize).unwrap();
                assert!(objects.insert((required.base, required.path.clone()), exact).is_none());
            }
            // Local SDK fixture receipts. The live ABI still uses only its already-qualified profiles.
            if exact_residual {
                let &(fragment_id, _) = plan.uncovered_fragments.first().unwrap();
                let fragment = session.manifest.fragments.iter()
                    .find(|fragment| u32::try_from(fragment.id).ok() == Some(fragment_id)).unwrap();
                let path = session.objects.file_path(&session.manifest, &fragment.files[0]).unwrap();
                let key = (None, path);
                let missing = objects.remove(&key).unwrap();
                Arc::get_mut(&mut session).unwrap().objects.receipts = std::mem::take(&mut objects);
                let incomplete = session.plan_scalar_exact_residual(digest, field_id).await.unwrap();
                let error = session.open_planned_index(incomplete).await.err().unwrap();
                assert!(error.to_string().contains("absent from the accepted exact receipt inventory"));
                objects = std::mem::take(&mut Arc::get_mut(&mut session).unwrap().objects.receipts);
                assert!(objects.insert(key, missing).is_none());
            }
            Arc::get_mut(&mut session).unwrap().objects.receipts = objects;
            #[cfg(feature = "official-candidate")]
            {
                let ids = roster.iter().map(|bytes| uuid::Uuid::from_slice(bytes).unwrap()).collect::<Vec<_>>();
                if exact_residual {
                    let (covered, coverage) = session.observe_scalar_i64_admitted_coverage(
                        digest, field_id, &ids, &plan.uncovered_fragments).await.unwrap();
                    assert_eq!(covered, (segment_count * 2) as u64);
                    assert_eq!(coverage, plan.residual_coverage_sha256());
                    assert!(session.observe_scalar_i64_roster(digest, field_id, &ids).await.is_err());
                    let (id, rows) = plan.uncovered_fragments[0];
                    assert!(session.observe_scalar_i64_admitted_coverage(
                        digest, field_id, &ids, &[(id, rows + 1)]).await.is_err());
                } else {
                    assert_eq!(session.observe_scalar_i64_roster(digest, field_id, &ids).await.unwrap(),
                        (segment_count * 2) as u64);
                    assert!(session.observe_scalar_i64_roster(digest, field_id, &ids[..segment_count - 1])
                        .await.is_err());
                }
            }
            if exact_residual {
                let absent = session.plan_scalar_exact_residual(digest, field_id).await.unwrap();
                let scope = session.open_planned_index(absent).await.unwrap();
                let result = session.collect_indexed_i64_addresses(digest, scope, -1).await.unwrap();
                assert!(result.addresses.is_empty());
                // Key 2 occurs only in the indexed population. The residual input
                // contains one matching 7 and one NULL, neither belongs here.
                let only_indexed = session.plan_scalar_exact_residual(digest, field_id).await.unwrap();
                let scope = session.open_planned_index(only_indexed).await.unwrap();
                let result = session.collect_indexed_i64_addresses(digest, scope, 2).await.unwrap();
                let page = result.read_page(digest, 0, 8, &["payload"]).await.unwrap();
                let payload = page.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(payload.values().as_ref(), &[21]);
            }
            let active = session.open_planned_index(plan).await.unwrap();
            let result = session.collect_indexed_i64_addresses(digest, active, 7).await.unwrap();
            let page = result.read_page(digest, 0, 8, &["key", "payload"]).await.unwrap();
            let keys = page.batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let payloads = page.batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(keys.values().as_ref(), &[7, 7, 7][..fragment_count]);
            assert_eq!(payloads.values().as_ref(), &[10, 20, 30][..fragment_count]);
            assert_eq!(page.total_matches, fragment_count);
            (manifest.version, field_id, schema_sha, manifest_bytes, files, roster)
        });
        #[cfg(not(feature = "native-owner-fixtures"))]
        {
            crate::ffi::selected_reader::tests::exercise_exact_multi_scalar_abi(
                version, field_id, schema_sha, manifest_bytes, files, roster, exact_residual,
            );
        }
        #[cfg(feature = "native-owner-fixtures")]
        let _ = (version, field_id, schema_sha, manifest_bytes, files, roster);
    }
}

impl SnapshotReadSession {
    fn index_plan_scope(&self) -> IndexPlanScope {
        IndexPlanScope {
            manifest_sha256: self.manifest_sha256,
            version: self.manifest.version,
            membership: self.membership.id().to_owned(),
            manifest_path: self.manifest_object.location().clone(),
            budget: (self.row_budget, self.metadata_budget, self.decoded_budget),
        }
    }

    /// Pick one exact logical index under the current release's contributor
    /// limit. Validate sibling names and UUIDs against the whole bounded
    /// inventory before returning any requirements to the catalog.
    async fn select_field_contributors(
        &self,
        manifest_sha256: [u8; 32],
        field_id: i32,
        limit: usize,
    ) -> Result<Vec<&IndexMetadata>> {
        let mut chosen = ManifestIndexContributors::new(field_id, limit)?;
        let mut offset = 0;
        loop {
            let page = self.index_inventory_page(
                manifest_sha256, offset, MAX_INDEX_PAGE_SEGMENTS,
            ).await?;
            for (relative, segment) in page.segments.iter().enumerate() {
                // Remapping/visibility indices still lack the same exact original contract.
                if self.manifest.uses_stable_row_ids() && lance_index::is_system_index(segment) {
                    return Err(invalid("Stable scalar query has unqualified system index dependencies"));
                }
                chosen.observe(offset + relative, segment)?;
            }
            let Some(next) = page.next_offset else { break; };
            offset = next;
        }

        let logical_name = chosen.logical_name()?;
        offset = 0;
        loop {
            let page = self.index_inventory_page(
                manifest_sha256, offset, MAX_INDEX_PAGE_SEGMENTS,
            ).await?;
            for (relative, segment) in page.segments.iter().enumerate() {
                chosen.require_unaliased(offset + relative, segment, logical_name)?;
            }
            let Some(next) = page.next_offset else { break; };
            offset = next;
        }
        Ok(chosen.into_canonical_order())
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

    // First exact search projection: the actual searched field and bounded
    // ordinary fixed-width values. The SDK score is emitted separately.
    pub(crate) fn require_official_projection(&self, field_name: &str, columns: &[&str]) -> Result<SchemaRef> {
        if columns.is_empty() || columns.len() > MAX_FIELDS || columns.iter().any(|column|
            matches!(*column, lance_core::ROW_ADDR | lance_core::ROW_ID | "_distance" | "_score"))
        {
            return Err(invalid("Invalid original official search projection"));
        }
        let projection = select_schema(&self.manifest, columns)?;
        let schema = Schema::from(&projection);
        if schema.fields().iter().any(|field| field.name() != field_name &&
            !matches!(field.data_type(), DataType::Int64 | DataType::Float32 |
                DataType::Float64 | DataType::Boolean))
        {
            return Err(invalid("Original search projection requires bounded ordinary fields"));
        }
        Ok(Arc::new(schema))
    }

    /// Original metadata-only planning against the accepted immutable manifest.
    /// It chooses one complete scalar segment and reports its finite physical
    /// dependencies. These are requirements, never fresh provider receipts.
    pub(crate) async fn plan_indexed_i64(
        &self, manifest_sha256: [u8; 32], field_id: i32,
    ) -> Result<ScalarIndexPlan> {
        self.plan_exact_index(manifest_sha256, field_id, IndexCohort::ScalarI64).await
    }

    pub(crate) async fn plan_scalar_contributors(
        &self, manifest_sha256: [u8; 32], field_id: i32, limit: usize,
    ) -> Result<ScalarIndexPlan> {
        if !(2..=MAX_QUERY_FRAGMENTS).contains(&limit) {
            return Err(invalid("Multi-contributor scalar plans need a bounded original contributor count"));
        }
        let plan = self.plan_index_contributors(manifest_sha256, field_id, IndexCohort::ScalarI64, limit, ScalarCoverage::Complete).await?;
        if plan.contributors.len() < 2 {
            return Err(invalid("Multi-contributor scalar plan cannot substitute a single segment"));
        }
        Ok(plan)
    }

    pub(crate) async fn plan_scalar_exact_residual(
        &self, manifest_sha256: [u8; 32], field_id: i32,
    ) -> Result<ScalarIndexPlan> {
        let plan = self.plan_index_contributors(manifest_sha256, field_id,
            IndexCohort::ScalarI64, 2, ScalarCoverage::ExactResidual).await?;
        if plan.contributors.len() != 2 {
            return Err(invalid("Residual scalar plan must name two original BTree contributors"));
        }
        Ok(plan)
    }

    pub(crate) async fn plan_official_search(
        &self, manifest_sha256: [u8; 32], field_id: i32, kind: OfficialSearchKind,
    ) -> Result<ExactIndexPlan> {
        self.plan_exact_index(manifest_sha256, field_id, IndexCohort::Search(kind)).await
    }

    async fn plan_exact_index(
        &self, manifest_sha256: [u8; 32], field_id: i32, cohort: IndexCohort,
    ) -> Result<ExactIndexPlan> {
        self.plan_index_contributors(manifest_sha256, field_id, cohort, 1, ScalarCoverage::Complete).await
    }

    async fn plan_index_contributors(
        &self, manifest_sha256: [u8; 32], field_id: i32, cohort: IndexCohort, limit: usize,
        coverage_policy: ScalarCoverage,
    ) -> Result<ExactIndexPlan> {
        if limit != 1 && !matches!(cohort, IndexCohort::ScalarI64) {
            return Err(invalid("Only exact scalar queries can plan multiple index contributors"));
        }
        if !self.manifest.base_paths.is_empty()
            || self.manifest.branch.is_some()
            || self.manifest.has_managed_blobs()
            || self.manifest.fragments.is_empty()
            || self.manifest.fragments.len() > MAX_QUERY_FRAGMENTS
        {
            return Err(invalid("Selected scalar query requires its bounded ordinary snapshot"));
        }
        let stable = self.manifest.uses_stable_row_ids();
        if matches!(cohort, IndexCohort::Search(_)) && !stable {
            return Err(invalid("Official search requires an original stable-row snapshot"));
        }
        if stable && (self.manifest.reader_feature_flags | self.manifest.writer_feature_flags)
            & (lance_table::feature_flags::FLAG_FRAG_REUSE_WITH_STABLE_ROW_IDS
                | lance_table::feature_flags::FLAG_FRAGMENT_REUSE_INDEX) != 0
        {
            return Err(invalid("Stable scalar query requires an ordinary unremapped snapshot"));
        }
        let segments = self.select_field_contributors(manifest_sha256, field_id, limit).await?;
        let segment = segments.first().copied().ok_or_else(|| invalid("Missing original index contributor"))?;
        if segments.iter().any(|item| item.base_id.is_some()
            || item.dataset_version > self.manifest.version
            || (stable && item.index_details.is_none()))
        {
            return Err(invalid("Selected index differs from the accepted scalar field"));
        }
        let field = self.manifest.schema.fields.iter()
            .find(|field| field.id == field_id)
            .ok_or_else(|| invalid("Selected scalar field is absent from the accepted schema"))?;
        let schema = self.schema();
        let arrow = schema.field_with_name(&field.name)?;
        if field.name.is_empty()
            || !field.name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(invalid("Selected index field has an unsupported identifier"));
        }
        match cohort {
            IndexCohort::ScalarI64 if arrow.data_type() != &DataType::Int64 =>
                return Err(invalid("Selected scalar query requires a supported integer field")),
            IndexCohort::Search(kind) => {
                kind.require_field(arrow)?;
                kind.require_metadata(segment)?;
            }
            _ => {}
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
        let declared_coverage = segments.iter().map(|item| {
            item.fragment_bitmap.as_ref().map(|coverage| (item.uuid, coverage))
                .ok_or_else(|| invalid("Selected index contributor has unknown coverage"))
        }).collect::<Result<Vec<_>>>()?;
        let facts = exact_index_coverage(&fragments, declared_coverage.iter().copied())?;
        if coverage_policy.allows_residual() {
            if !stable || !matches!(cohort, IndexCohort::ScalarI64) || facts.covered_rows == 0
                || facts.covered_rows == rows || facts.uncovered_fragments.is_empty()
            {
                return Err(invalid("Residual scalar query requires a partially indexed stable snapshot"));
            }
            let identity_bytes = rows as usize * STABLE_IDENTITY_ROW_BYTES;
            residual_page_budget((rows - facts.covered_rows) as usize, self.decoded_budget - identity_bytes)?;
        } else if facts.covered_rows != rows || !facts.uncovered_fragments.is_empty() {
            return Err(invalid("Selected index contributors do not cover the whole snapshot"));
        }

        let fragment_rows = fragments.iter().copied().collect::<BTreeMap<_, _>>();
        let mut contributors = Vec::with_capacity(segments.len());
        let mut index_paths = Vec::new();
        for (item, (_, coverage)) in segments.into_iter().zip(declared_coverage) {
            // Coverage already proves these IDs belong to the same immutable snapshot.
            let contributor_rows = coverage.iter().try_fold(0u64, |total, fragment| {
                fragment_rows.get(&fragment).and_then(|rows| total.checked_add(*rows))
                    .ok_or_else(|| invalid("Selected contributor lacks its original physical row count"))
            })?;
            let declared_files = item.files.as_ref().filter(|files|
                !files.is_empty() && files.len() <= MAX_INDEX_FILE_PAGE)
                .ok_or_else(|| invalid("Selected index contributor file declarations are unavailable or unbounded"))?;
            let mut paths = Vec::with_capacity(declared_files.len());
            for file in declared_files {
                let path = self.objects.index_file_path(&self.manifest, item, file)?;
                if file.size_bytes == 0 || requirements.len() >= MAX_PARTITION_REQUIREMENTS
                    || requirements.insert(path.clone(), Some(file.size_bytes)).is_some()
                {
                    return Err(invalid("Selected index contributor repeats or exceeds its original object scope"));
                }
                index_paths.push(path.clone());
                paths.push(path);
            }
            contributors.push(ExactIndexContributor {
                uuid: item.uuid, address_domain: item.results_are_row_addrs(), fragments: coverage.clone(),
                rows: contributor_rows, paths,
            });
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
        Ok(ExactIndexPlan {
            scope: self.index_plan_scope(),
            cohort,
            segment_uuid: segment.uuid, segment_name: segment.name.clone(), field_name: field.name.clone(),
            index_details_sha256: match cohort {
                IndexCohort::ScalarI64 => None,
                IndexCohort::Search(_) => Some(official_index_details_sha256(&segment)?),
            },
            segment_address_domain: segment.results_are_row_addrs(), contributors,
            stable, fragments, rows, objects, index_paths, uncovered_fragments: facts.uncovered_fragments,
        })
    }

    /// Freeze the exact same manifest-only session after planning, using only
    /// the original selected members which belong to its existing joined task.
    /// No unrelated object callback may be opened before this plan is checked.
    pub(crate) fn hydrate_scalar_exact(self: Arc<Self>, task: &Arc<JoinedReadTask>,
        plan: ScalarIndexPlan, selected: HashMap<(Option<u32>, Path), ExactObject>) -> Result<HydratedScalarIndex> {
        if !matches!(plan.cohort, IndexCohort::ScalarI64) {
            return Err(invalid("Scalar hydration requires an original scalar plan"));
        }
        let session = self.hydrate_index_exact(task, &plan, selected)?;
        Ok(HydratedScalarIndex { session, plan })
    }

    pub(crate) fn hydrate_index_exact(self: Arc<Self>, task: &Arc<JoinedReadTask>,
        planned: &ExactIndexPlan, selected: HashMap<(Option<u32>, Path), ExactObject>) -> Result<Arc<Self>> {
        planned.scope.require_current(&self.index_plan_scope())?;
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
    async fn open_indexed_i64(&self, manifest_sha256: [u8; 32], field_id: i32) -> Result<AcceptedIndexQuery> {
        self.open_exact_index(manifest_sha256, field_id, IndexCohort::ScalarI64).await
    }

    async fn open_exact_index(&self, manifest_sha256: [u8; 32], field_id: i32,
        cohort: IndexCohort) -> Result<AcceptedIndexQuery> {
        let plan = self.plan_exact_index(manifest_sha256, field_id, cohort).await?;
        self.open_planned_index(plan).await
    }

    async fn open_planned_index(&self, plan: ExactIndexPlan) -> Result<AcceptedIndexQuery> {
        plan.scope.require_current(&self.index_plan_scope())?;
        let mut objects = HashMap::with_capacity(plan.objects.len() + 1);
        objects.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        for requirement in &plan.objects {
            let receipt = self.objects.require(requirement.base, &requirement.path)?;
            if requirement.expected_bytes.is_some_and(|size| size != receipt.size()) {
                return Err(invalid("Selected scalar declaration differs from its original exact receipt"));
            }
            objects.insert(requirement.path.clone(), receipt.clone());
        }
        // The entire manifest-derived receipt inventory must be present before
        // contacting any index object. This includes uncovered DATA dependencies.
        for path in &plan.index_paths {
            let receipt = objects.get(path)
                .ok_or_else(|| invalid("Selected index has no original admitted receipt"))?;
            receipt.verify().await?;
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
        let resolver = Arc::new(crate::read::managed::CatalogReadResolver::new(
            base.clone(), location,
        ));
        // The one bounded receipt inventory backs the entire SDK operation,
        // including index metadata, index payload and any exact data reads.
        let owner = Arc::new(ExactReadOnlyStore::with_inventory(objects, self.metadata_budget)?);
        let sdk = Arc::new(crate::storage::sdk::scoped_lance_store(owner.clone()));
        // BM25 verifies every posting against the original rows. Its prewarm
        // needs a resident cache within the same admitted decoded-byte grant.
        let index_cache = match plan.cohort {
            IndexCohort::Search(OfficialSearchKind::Utf8Bm25SimpleEnglishV15) => self.decoded_budget / 4,
            _ => 0,
        };
        let session = Arc::new(Session::new(index_cache, SDK_IO_BYTES as usize, Default::default()));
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
        Ok(AcceptedIndexQuery {
            dataset,
            owner,
            manifest_object: self.manifest_object.clone(),
            index_paths: plan.index_paths,
            field_name: plan.field_name,
            segment_name: plan.segment_name,
            segment_uuid: plan.segment_uuid,
            fragments: plan.fragments,
            rows: plan.rows, stable: plan.stable, segment_address_domain: plan.segment_address_domain,
            contributors: plan.contributors, uncovered_fragments: plan.uncovered_fragments,
        })
    }

    async fn original_index_population(&self, scope: &AcceptedIndexQuery) -> Result<(Vec<u64>, Vec<u64>)> {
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

    /// Exact bounded source population used by the official vector/FTS
    /// builder and by a separately reopened candidate observer. The source
    /// field's typed values and stable identity are not inferred from INDEX.
    pub(super) async fn read_official_search_source(
        &self, dataset: &Dataset, field_name: &str, kind: OfficialSearchKind,
        expected_rows: u64,
    ) -> Result<RecordBatch> {
        let mut scanner = dataset.scan();
        scanner.project(&[field_name])?.with_row_id().with_row_address()
            .batch_size(128).batch_size_bytes(SDK_IO_BYTES);
        let batch = scanner.try_into_batch().await?;
        if batch.num_rows() as u64 != expected_rows
            || batch.get_array_memory_size() > self.decoded_budget / 4 {
            return Err(invalid("Official index source differs from its bounded original population"));
        }
        let field = batch.column_by_name(field_name)
            .ok_or_else(|| invalid("Official search source lacks its admitted field"))?;
        let ids = batch.column_by_name(lance_core::ROW_ID)
            .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| invalid("Official search source has no stable row IDs"))?;
        let addresses = batch.column_by_name(lance_core::ROW_ADDR)
            .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| invalid("Official search source has no original row addresses"))?;
        let original = self.stable_scope().await?;
        let mut seen = HashSet::with_capacity(batch.num_rows());
        if ids.null_count() != 0 || addresses.null_count() != 0
            || original.visible_rows() != expected_rows {
            return Err(invalid("Official search source lacks a complete stable row population"));
        }
        for row in 0..batch.num_rows() {
            if !seen.insert(ids.value(row))
                || u64::from(original.resolve(ids.value(row))?.address()) != addresses.value(row) {
                return Err(invalid("Official search source differs from its accepted stable identity"));
            }
        }
        kind.require_values(field.as_ref())?;
        Ok(batch)
    }

    // The exact provider proof is the neutral plan plus stable scope, while
    // vector distances and BM25 result scores are always the official SDK's.
    pub(crate) async fn query_official_search(
        &self, manifest_sha256: [u8; 32], field_id: i32, expected_segment: uuid::Uuid,
        kind: OfficialSearchKind, query: &OfficialSearchQuery,
    ) -> Result<OfficialSearchResult> {
        self.query_official_search_projected(manifest_sha256, field_id, expected_segment, kind, query, None).await
    }

    pub(crate) async fn query_official_search_projected(
        &self, manifest_sha256: [u8; 32], field_id: i32, expected_segment: uuid::Uuid,
        kind: OfficialSearchKind, query: &OfficialSearchQuery, columns: Option<&[&str]>,
    ) -> Result<OfficialSearchResult> {
        let scope = self.open_exact_index(manifest_sha256, field_id, IndexCohort::Search(kind)).await?;
        let projected_schema = columns.map(|columns| self.require_official_projection(&scope.field_name, columns))
            .transpose()?;
        if !scope.stable || scope.segment_address_domain || scope.segment_uuid != expected_segment {
            return Err(invalid("Official search query differs from its original stable segment"));
        }
        let max_hits = query.require_kind(kind, scope.rows)?;
        // Inspect the real physical vector index, not the declared Any
        // metadata alone. This first exact IVF_FLAT contract searches every
        // row of one partition (no ANN omission or implicit fallback).
        if matches!(kind, OfficialSearchKind::IvfFlatL2 { .. }) {
            let logical = scope.dataset.open_logical_vector_index(
                &scope.field_name, &scope.segment_name,
            ).await?;
            if logical.num_rows_per_segment() != vec![(scope.segment_uuid, scope.rows)]
                || logical.as_ivf().map_or(true, |ivf|
                    ivf.num_partitions_per_segment() != vec![(scope.segment_uuid, 1)])
                || scope.dataset.vector_index_types(&scope.field_name, &[scope.segment_uuid]).await?
                    != vec![IndexType::IvfFlat] {
                return Err(invalid("Official vector search lacks one complete physical IVF_FLAT segment"));
            }
        }
        let mut scanner = scope.dataset.scan();
        let score_name = match query {
            OfficialSearchQuery::VectorL2 { values, k } => {
                let vector = arrow_array::Float32Array::from(values.clone());
                scanner.nearest(&scope.field_name, &vector, *k)?
                    .with_index_segments(vec![scope.segment_uuid])?
                    .nprobes(1).distance_metric("l2".try_into()
                        .map_err(|error| invalid(format!("Official L2 metric unavailable: {error}")))?);
                lance_index::vector::DIST_COL
            }
            OfficialSearchQuery::Bm25Match { text, limit } => {
                use lance_index::scalar::FullTextSearchQuery;
                scanner.full_text_search(FullTextSearchQuery::new(text.clone())
                    .with_column(scope.field_name.clone())?
                    .limit(Some(*limit as i64)).wand_factor(Some(1.0)))?;
                "_score"
            }
        };
        // Select the SDK score explicitly alongside the original field. The
        // Native projection reuses the same stable IDs and row addresses.
        scanner.project(&[scope.field_name.as_str(), score_name])?
            .disable_scoring_autoprojection().with_row_id().with_row_address()
            .with_fragments(self.manifest.fragments.iter().cloned().collect())
            .batch_size(128).batch_size_bytes(SDK_IO_BYTES);
        let batch = scanner.try_into_batch().await?;
        scope.require_index_consumption()?;
        let ids = batch.column_by_name(lance_core::ROW_ID)
            .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| invalid("Official search result lacks original row IDs"))?;
        let addresses = batch.column_by_name(lance_core::ROW_ADDR)
            .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| invalid("Official search result lacks original row addresses"))?;
        let scores = batch.column_by_name(score_name)
            .and_then(|array| array.as_any().downcast_ref::<arrow_array::Float32Array>())
            .ok_or_else(|| invalid("Official search result lacks the typed SDK score"))?;
        if batch.num_rows() > max_hits || batch.get_array_memory_size() > self.decoded_budget / 4
            || ids.null_count() != 0 || addresses.null_count() != 0 || scores.null_count() != 0 {
            return Err(invalid("Official search result exceeds its admitted typed result bound"));
        }
        let expected = self.stable_scope().await?;
        let mut seen = HashSet::with_capacity(batch.num_rows());
        let mut prior_score = None;
        for row in 0..batch.num_rows() {
            let score = scores.value(row);
            if !score.is_finite() || score < 0.0 || !seen.insert(ids.value(row))
                || u64::from(expected.resolve(ids.value(row))?.address()) != addresses.value(row) {
                return Err(invalid("Official search result differs from original stable row evidence"));
            }
            if let Some(prior) = prior_score {
                let sorted = match query {
                    OfficialSearchQuery::VectorL2 { .. } => prior <= score,
                    OfficialSearchQuery::Bm25Match { .. } => prior >= score,
                };
                if !sorted { return Err(invalid("Official search ranking differs from its SDK order")); }
            }
            prior_score = Some(score);
        }
        if matches!(query, OfficialSearchQuery::VectorL2 { .. }) && batch.num_rows() != max_hits {
            return Err(invalid("Complete official IVF_FLAT query returned an incomplete top-k"));
        }
        let mut output = None;
        if batch.num_rows() != 0 {
            let mut read_fields = columns.map(|columns| columns.to_vec()).unwrap_or_default();
            if !read_fields.contains(&scope.field_name.as_str()) { read_fields.push(&scope.field_name); }
            let projection = select_schema(&self.manifest, &read_fields)?;
            let original = TakeBuilder::try_new_from_ids(Arc::new(scope.dataset.clone()),
                ids.values().to_vec(), projection.into())?.with_row_address(true).execute().await?;
            let original_addresses = original.column_by_name(lance_core::ROW_ADDR)
                .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| invalid("Original search readback lacks physical row addresses"))?;
            let values = original.column_by_name(&scope.field_name)
                .ok_or_else(|| invalid("Original search readback lacks its field"))?;
            let actual = batch.column_by_name(&scope.field_name)
                .ok_or_else(|| invalid("Official search result lacks its field"))?;
            if original.get_array_memory_size() > self.decoded_budget / 4
                || original_addresses.null_count() != 0 || original_addresses.values().as_ref() != addresses.values().as_ref()
                || values.to_data() != actual.to_data() {
                return Err(invalid("Official search field differs from its exact original readback"));
            }
            kind.require_values(values.as_ref())?;
            if let OfficialSearchQuery::VectorL2 { values: query, .. } = query {
                let vectors = values.as_any().downcast_ref::<arrow_array::FixedSizeListArray>()
                    .ok_or_else(|| invalid("Official vector readback lacks fixed-size values"))?;
                for row in 0..vectors.len() {
                    let value = vectors.value(row);
                    let vector = value.as_any().downcast_ref::<arrow_array::Float32Array>()
                        .ok_or_else(|| invalid("Official vector readback lacks F32 values"))?;
                    let exact = vector.values().iter().zip(query).map(|(value, target)| {
                        let difference = f64::from(*value) - f64::from(*target);
                        difference * difference
                    }).sum::<f64>();
                    let score = f64::from(scores.value(row));
                    if !exact.is_finite() || (exact - score).abs() > 1.0e-5 * exact.max(1.0) {
                        return Err(invalid("Official IVF_FLAT distance differs from its original F32 values"));
                    }
                }
            }
            if let Some(schema) = projected_schema.as_ref() {
                let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
                fields.push(Arc::new(Field::new(score_name, DataType::Float32, false)));
                let mut arrays = schema.fields().iter().map(|field|
                    original.column_by_name(field.name()).cloned()
                        .ok_or_else(|| invalid("Official search lacks its original projected field")))
                    .collect::<Result<Vec<_>>>()?;
                arrays.push(batch.column_by_name(score_name).unwrap().clone());
                let projected = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
                if projected.get_array_memory_size() > self.decoded_budget / 4 {
                    return Err(invalid("Official search projection exceeds its original decoded budget"));
                }
                output = Some(projected);
            }
        } else if let Some(schema) = projected_schema {
            let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
            fields.push(Arc::new(Field::new(score_name, DataType::Float32, false)));
            output = Some(RecordBatch::new_empty(Arc::new(Schema::new(fields))));
        }
        Ok(OfficialSearchResult { segment_uuid: scope.segment_uuid, batch: output.unwrap_or(batch) })
    }

    #[cfg(feature = "official-candidate")]
    pub(crate) async fn observe_official_search_coverage(
        &self, manifest_sha256: [u8; 32], field_id: i32, expected_segment: uuid::Uuid,
        kind: OfficialSearchKind,
    ) -> Result<u64> {
        let scope = self.open_exact_index(manifest_sha256, field_id, IndexCohort::Search(kind)).await?;
        if !scope.stable || scope.segment_address_domain || scope.segment_uuid != expected_segment {
            return Err(invalid("Observed official index differs from its original stable row segment"));
        }
        let original = self.read_official_search_source(&scope.dataset, &scope.field_name, kind, scope.rows).await?;
        let original_ids = original.column_by_name(lance_core::ROW_ID)
            .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| invalid("Original complete source lacks stable IDs"))?;
        match kind {
            OfficialSearchKind::IvfFlatL2 { dimensions } => {
                // Verify the actual official segment can return every source
                // row in one exhaustive exact L2 query. Distances are checked
                // against readback in the same immutable provider scope.
                let query = OfficialSearchQuery::VectorL2 {
                    values: vec![0.0; dimensions as usize], k: scope.rows as usize,
                };
                drop(scope);
                let actual = self.query_official_search(manifest_sha256, field_id, expected_segment,
                    kind, &query).await?;
                let ids = actual.batch.column_by_name(lance_core::ROW_ID)
                    .and_then(|array| array.as_any().downcast_ref::<UInt64Array>())
                    .ok_or_else(|| invalid("Official vector observation lacks stable IDs"))?;
                let expected = original_ids.values().iter().copied().collect::<HashSet<_>>();
                if ids.values().iter().copied().collect::<HashSet<_>>() != expected {
                    return Err(invalid("Official vector index lacks the complete original stable population"));
                }
                Ok(original.num_rows() as u64)
            }
            OfficialSearchKind::Utf8Bm25SimpleEnglishV15 => {
                use lance_index::{
                    prefilter::NoFilter,
                    scalar::inverted::{
                        InvertedIndex, document_tokenizer::DocType,
                        query::{FtsSearchParams, Operator, Tokens},
                    },
                };
                let index = scope.dataset.open_scalar_index(
                    &scope.field_name, &scope.segment_uuid, &NoOpMetricsCollector,
                ).await?;
                let inverted = index.as_any().downcast_ref::<InvertedIndex>()
                    .ok_or_else(|| invalid("Observed official BM25 segment is not an actual inverted index"))?;
                if index.index_type() != IndexType::Inverted || index.results_are_row_addresses()
                    || index.statistics()?.get("num_docs").and_then(|value| value.as_u64()) != Some(scope.rows) {
                    return Err(invalid("Official BM25 physical document population differs from its original rows"));
                }
                let text = original.column_by_name(&scope.field_name)
                    .and_then(|array| array.as_any().downcast_ref::<arrow_array::StringArray>())
                    .ok_or_else(|| invalid("Original BM25 source lacks its UTF8 field"))?;
                // Independent official analyzer over the original values;
                // compare the exact stable-ID posting set for each admitted
                // token. Bound the vocabulary and every retained association
                // using the same original decoded memory grant.
                let mut tokenizer = OfficialSearchKind::bm25_params().build()?;
                let mut expected = BTreeMap::<String, HashSet<u64>>::new();
                let mut bytes = 0usize;
                for row in 0..text.len() {
                    let mut docs = tokenizer.token_streams_for_doc(text.value(row))?;
                    if docs.len() != 1 {
                        return Err(invalid("Official BM25 source changed its row document granularity"));
                    }
                    let document = docs.pop()
                        .ok_or_else(|| invalid("Official tokenizer returned no row document"))?;
                    for token in document {
                        bytes = bytes.checked_add(token.text.len() + 64)
                            .filter(|size| *size <= self.decoded_budget / 4)
                            .ok_or_else(|| invalid("Official BM25 observation exceeds its admitted token memory"))?;
                        expected.entry(token.text).or_default().insert(original_ids.value(row));
                        if expected.len() > MAX_QUERY_ROWS as usize {
                            return Err(invalid("Official BM25 initial observation vocabulary exceeds its bound"));
                        }
                    }
                }
                // Force the actual physical official index's postings to be
                // opened, even if the entire original corpus tokenizes empty.
                index.prewarm().await?;
                for (term, expected_ids) in expected {
                    let tokens = Tokens::try_from_parts(vec![term], vec![0], vec![0], DocType::Text)?;
                    let params = FtsSearchParams::new()
                        .with_limit(Some(scope.rows as usize)).with_wand_factor(1.0);
                    let (ids, scores) = inverted.bm25_search(
                        Arc::new(tokens), Arc::new(params), Operator::Or,
                        Arc::new(NoFilter), Arc::new(NoOpMetricsCollector), None,
                    ).await?;
                    if ids.len() != scores.len() || ids.len() != expected_ids.len()
                        || ids.into_iter().collect::<HashSet<_>>() != expected_ids
                        || scores.iter().any(|score| !score.is_finite() || *score < 0.0) {
                        return Err(invalid("Official BM25 postings differ from their original stable row corpus"));
                    }
                }
                scope.require_index_consumption()?;
                Ok(scope.rows)
            }
        }
    }

    /// Independent positive publication observation. Compare every original
    /// fixed-width value and its exact physical/row identity to the official
    /// single BTree search result, including nulls. The bounded population and
    /// same original joined read owner are retained across all distinct values.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn observe_scalar_i64_coverage(
        &self, manifest_sha256: [u8; 32], field_id: i32, expected_segment: uuid::Uuid,
    ) -> Result<u64> {
        self.observe_scalar_i64_roster(manifest_sha256, field_id, &[expected_segment]).await
    }

    /// Verify all original values by physical contributor, not a sampled or merged count.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn observe_scalar_i64_roster(
        &self, manifest_sha256: [u8; 32], field_id: i32, expected_segments: &[uuid::Uuid],
    ) -> Result<u64> {
        self.observe_scalar_i64_admitted_coverage(manifest_sha256, field_id, expected_segments, &[])
            .await.map(|(covered, _)| covered)
    }

    /// Observe only explicitly admitted coverage; an empty residual means full coverage.
    /// The independently reopened manifest must reproduce both exact populations.
    #[cfg(feature = "official-candidate")]
    pub(crate) async fn observe_scalar_i64_admitted_coverage(
        &self, manifest_sha256: [u8; 32], field_id: i32, expected_segments: &[uuid::Uuid],
        expected_uncovered: &[(u32, u64)],
    ) -> Result<(u64, Option<[u8; 32]>)> {
        let (covered, residual, _) = self.observe_scalar_i64_population(
            manifest_sha256, field_id, expected_segments, expected_uncovered,
        ).await?;
        Ok((covered, residual))
    }

    /// Bind the original stable identities and nullable values in physical order.
    /// A complete rewrite preserves that order while allocating new addresses.
    #[cfg(feature = "official-candidate")]
    pub(super) async fn observe_scalar_i64_population(
        &self, manifest_sha256: [u8; 32], field_id: i32, expected_segments: &[uuid::Uuid],
        expected_uncovered: &[(u32, u64)],
    ) -> Result<(u64, Option<[u8; 32]>, [u8; 32])> {
        let count = require_scalar_observation_roster(expected_segments)?;
        let plan = if !expected_uncovered.is_empty() {
            self.plan_scalar_exact_residual(manifest_sha256, field_id).await?
        } else if count == 1 {
            self.plan_indexed_i64(manifest_sha256, field_id).await?
        } else {
            self.plan_scalar_contributors(manifest_sha256, field_id, count).await?
        };
        if !plan.stable || plan.contributors.iter().any(|contributor| !contributor.address_domain)
            || !plan.scalar_contributor_uuids().eq(expected_segments.iter().map(uuid::Uuid::as_bytes))
            || plan.uncovered_fragments.as_slice() != expected_uncovered
        {
            return Err(invalid("Scalar observation differs from its admitted stable BTree coverage"));
        }
        let residual_digest = plan.residual_coverage_sha256();
        let scope = self.open_planned_index(plan).await?;
        let (population, row_ids) = self.original_index_population(&scope).await?;
        let mut logical = Sha256::new();
        logical.update(b"pangrova.lance.btree-rewrite-population.v1\0");
        logical.update(field_id.to_be_bytes());
        logical.update((row_ids.len() as u64).to_be_bytes());
        for id in &row_ids { logical.update(id.to_be_bytes()); }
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
        let mut contributor_by_fragment = HashMap::new();
        let mut expected = Vec::with_capacity(scope.contributors.len());
        for (ordinal, contributor) in scope.contributors.iter().enumerate() {
            expected.push(BTreeMap::<Option<i64>, Vec<u64>>::new());
            for original in contributor.fragments.iter() {
                if contributor_by_fragment.insert(original, ordinal).is_some() {
                    return Err(invalid("Observed scalar contributors repeat an original fragment"));
                }
            }
        }
        let mut residual = expected_uncovered.iter().copied().collect::<BTreeMap<_, _>>();
        for (offset, address) in population.iter().enumerate() {
            let fragment = (*address >> 32) as u32;
            if let Some(&ordinal) = contributor_by_fragment.get(&fragment) {
                let value = (!values.is_null(offset)).then(|| values.value(offset));
                logical.update([u8::from(value.is_some())]);
                if let Some(key) = value { logical.update(key.to_be_bytes()); }
                expected[ordinal].entry(value).or_default().push(*address);
            } else {
                let remaining = residual.get_mut(&fragment)
                    .ok_or_else(|| invalid("Scalar observation lacks original coverage for a physical row"))?;
                *remaining = remaining.checked_sub(1)
                    .ok_or_else(|| invalid("Scalar observation exceeds the original residual row population"))?;
            }
        }
        if residual.values().any(|rows| *rows != 0) {
            return Err(invalid("Scalar observation did not consume its complete original residual population"));
        }

        let mut covered = 0u64;
        for (contributor, groups) in scope.contributors.iter().zip(expected) {
            let index = scope.dataset.open_scalar_index(
                &scope.field_name, &contributor.uuid, &NoOpMetricsCollector,
            ).await?;
            if index.index_type() != IndexType::BTree || !index.results_are_row_addresses() {
                return Err(invalid("Scalar observation differs from the official BTree row domain"));
            }
            let mut observed_rows = 0u64;
            for (value, exact) in groups {
                let query = match value {
                    Some(value) => SargableQuery::Equals(ScalarValue::Int64(Some(value))),
                    None => SargableQuery::IsNull(),
                };
                let SearchResult::Exact(result) = index.search(&query, &NoOpMetricsCollector).await? else {
                    return Err(invalid("Scalar observation did not return a complete exact result"));
                };
                if result.len() != Some(exact.len() as u64) || exact.iter().any(|address| !result.selected(*address)) {
                    return Err(invalid("Official BTree contributor differs from its original visible values"));
                }
                observed_rows = observed_rows.checked_add(exact.len() as u64)
                    .ok_or_else(|| invalid("Scalar contributor coverage count overflow"))?;
            }
            scope.require_contributor_consumption(contributor)?;
            if observed_rows != contributor.rows {
                return Err(invalid("Official BTree contributor differs from its original population"));
            }
            covered = covered.checked_add(observed_rows)
                .ok_or_else(|| invalid("Scalar coverage count overflow"))?;
        }
        let uncovered = expected_uncovered.iter().map(|(_, count)| count).sum::<u64>();
        if covered.checked_add(uncovered) != Some(scope.rows) {
            return Err(invalid("Scalar candidate coverage differs from the original accepted population"));
        }
        Ok((covered, residual_digest, logical.finalize().into()))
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
        let filter = format!("`{}` = {value}", scope.field_name);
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
        self.collect_indexed_i64_addresses(manifest_sha256, scope, value).await
    }

    #[cfg(test)]
    pub(super) async fn original_three_segment_matches(
        &self, manifest_sha256: [u8; 32], field_id: i32, value: i64,
    ) -> Result<IndexedRowAddresses> {
        let original = self.plan_scalar_contributors(manifest_sha256, field_id, 3).await?;
        let scope = self.open_planned_index(original).await?;
        self.collect_indexed_i64_addresses(manifest_sha256, scope, value).await
    }

    // Read only the immutable uncovered population; this is not a generic scanner fallback.
    async fn read_uncovered_scalar_matches(&self, scope: &AcceptedIndexQuery,
        population: &[u64], row_ids: &[u64], fragments: &roaring::RoaringBitmap,
        key: i64, decoded_budget: usize,
    ) -> Result<HashSet<u64>> {
        let expected = scope.uncovered_fragments.iter().try_fold(0usize, |total, (_, rows)| {
            usize::try_from(*rows).ok().and_then(|count| total.checked_add(count))
                .ok_or_else(|| invalid("Uncovered scalar population exceeds its row budget"))
        })?;
        let page_budget = residual_page_budget(expected, decoded_budget)?;
        let page_rows = MAX_INDEX_PAGE_SEGMENTS.min(page_budget / SCALAR_PAGE_ROW_BYTES);
        if page_rows == 0 || expected > population.len() || population.len() != row_ids.len() {
            return Err(invalid("Uncovered scalar scope lacks an exact bounded population"));
        }
        let projection = select_schema(&self.manifest, &[scope.field_name.as_str()])?;
        let mut matched = HashSet::new();
        let mut visited = 0usize;
        for (physical, stable) in population.chunks(page_rows).zip(row_ids.chunks(page_rows)) {
            let (addresses, ids): (Vec<_>, Vec<_>) = physical.iter().copied().zip(stable.iter().copied())
                .filter(|(address, _)| fragments.contains((*address >> 32) as u32)).unzip();
            if addresses.is_empty() {
                continue;
            }
            let batch = TakeBuilder::try_new_from_ids(Arc::new(scope.dataset.clone()),
                ids, projection.clone().into())?.with_row_address(true).execute().await?;
            let actual = batch.column_by_name(lance_core::ROW_ADDR)
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| invalid("Uncovered scalar batch lacks its original physical addresses"))?;
            let values = batch.column_by_name(&scope.field_name)
                .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| invalid("Uncovered scalar batch lacks its original typed values"))?;
            if batch.num_rows() != addresses.len() || actual.null_count() != 0
                || actual.values().as_ref() != addresses.as_slice() || batch.get_array_memory_size() > page_budget
            {
                return Err(invalid("Uncovered scalar batch differs from its exact bounded addresses"));
            }
            visited += addresses.len();
            for (row, address) in addresses.into_iter().enumerate() {
                if !values.is_null(row) && values.value(row) == key && !matched.insert(address) {
                    return Err(invalid("Uncovered scalar batch repeated an original address"));
                }
            }
        }
        if visited != expected {
            return Err(invalid("Uncovered scalar scan did not consume its original population"));
        }
        Ok(matched)
    }

    async fn collect_indexed_i64_addresses(&self, manifest_sha256: [u8; 32],
        scope: AcceptedIndexQuery, value: i64) -> Result<IndexedRowAddresses> {
        let query = SargableQuery::Equals(ScalarValue::Int64(Some(value)));
        let mut verified = Vec::with_capacity(scope.contributors.len());
        for contributor in &scope.contributors {
            let index = scope.dataset.open_scalar_index(
                &scope.field_name, &contributor.uuid, &NoOpMetricsCollector,
            ).await?;
            if !scope.uncovered_fragments.is_empty() && index.index_type() != IndexType::BTree {
                return Err(invalid("Uncovered scalar reads require their original official BTree cohort"));
            }
            if scope.stable && (!matches!(index.index_type(), IndexType::BTree | IndexType::Bitmap)
                || index.results_are_row_addresses() != contributor.address_domain)
            {
                return Err(invalid("Stable scalar contributor lacks its qualified official row identity domain"));
            }
            let SearchResult::Exact(selection) = index.search(&query, &NoOpMetricsCollector).await?
            else {
                return Err(invalid("Selected scalar contributor did not return an exact result"));
            };
            scope.require_contributor_consumption(contributor)?;
            let matches = selection.len().filter(|count| *count <= contributor.rows)
                .ok_or_else(|| invalid("Selected scalar result lacks a bounded contributor cardinality"))?;
            verified.push((contributor, matches, selection));
        }
        let (population, row_ids) = self.original_index_population(&scope).await?;
        let selections = verified.iter().map(|(contributor, matches, selection)| ScalarSegmentSelection {
            fragments: &contributor.fragments,
            address_domain: contributor.address_domain,
            matches: *matches,
            selected: |id| selection.selected(id),
        }).collect::<Vec<_>>();
        let decoded_budget = if scope.stable {
            self.decoded_budget - scope.rows as usize * STABLE_IDENTITY_ROW_BYTES
        } else { self.decoded_budget };
        let (addresses, selected_ids) = if scope.uncovered_fragments.is_empty() {
            collect_exact_scalar_matches(population, row_ids, &selections)?
        } else {
            let fragments = scope.uncovered_fragments.iter().map(|(id, _)| *id)
                .collect::<roaring::RoaringBitmap>();
            let addresses = self.read_uncovered_scalar_matches(
                &scope, &population, &row_ids, &fragments, value, decoded_budget,
            ).await?;
            collect_scalar_matches_with_residual(population, row_ids, &selections,
                Some(ScalarResidualSelection { fragments: &fragments, addresses }))?
        };

        // Re-read the selected key values using the same exact SDK scope
        // before returning row addresses. The index is not an independent
        // data authority, even when its declared result is exact.
        if !addresses.is_empty() {
            let projection = select_schema(&self.manifest, &[scope.field_name.as_str()])?;
            let read_rows = MAX_INDEX_PAGE_SEGMENTS.min(decoded_budget / SCALAR_PAGE_ROW_BYTES);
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
