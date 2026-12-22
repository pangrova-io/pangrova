//! Private ordinary stable-row compaction candidate. The exact accepted
//! source owner supplies reads; a fresh local per-attempt owner supplies
//! generated data writes. The official SDK plans, executes and builds the
//! single-version rewrite. No provider mutation, publication or GC occurs.
use super::*;
use super::ordinary_compaction_descriptor::{hash_frame, DescriptorBuilder, OriginalGroupFacts};
pub(crate) use super::ordinary_compaction_descriptor::OrdinaryCompactionDescriptor;
use std::path::Path as FsPath;
use futures::stream::BoxStream;
use lance::{
    dataset::{builder::DatasetBuilder, optimize::{
        CompactionMode, CompactionOptions, CompactionPlan, CompactionScope, CompactionTask,
        CompactionTaskKind, DefaultCompactionPlanner, RewriteResult, SourceBudgetMode,
    }},
    session::Session, Dataset,
};
use lance_file::{reader::FileReaderOptions, version::{ConcreteFileVersion, LanceFileVersion}};
use lance_table::{
    format::pb,
    transaction::{Operation, RewriteGroup, Transaction, TransactionBuilder},
};
use prost::Message;
use object_store::ObjectStore;
use crate::{
    read::managed::CatalogReadResolver,
    read::row_lineage::visit_inline_lineage,
    write::snapshot_change::{build_ordinary_rewrite, PreparedSnapshotChange},
    write::private_generated_stage::{GeneratedStageOverlay, GeneratedStageStore},
};

const TRANSFER_CHUNK: usize = 64 * 1024;
const MAX_STAGE_OUTPUTS: usize = 256;

// The indexed rewrite remains disabled at admission until the official remap
// receipt and publication path can consume this classification. The first
// bounded cohort has disjoint coverage for one logical BTree index.
fn classify_scalar_rewrite_groups(
    original: &roaring::RoaringBitmap,
    contributors: &[(uuid::Uuid, roaring::RoaringBitmap)],
    groups: &[Vec<u32>],
) -> Result<Vec<Option<uuid::Uuid>>> {
    let limit = super::index_query::MAX_QUERY_FRAGMENTS as u64;
    if original.is_empty() || original.len() > limit || contributors.is_empty()
        || contributors.len() as u64 > limit || groups.is_empty() || groups.len() as u64 > limit
    {
        return Err(invalid("Indexed rewrite needs a bounded original fragment plan"));
    }
    let mut ownership = HashMap::new();
    let mut indices = HashSet::new();
    for (uuid, fragments) in contributors {
        if uuid.is_nil() || !indices.insert(*uuid) || fragments.is_empty() || !fragments.is_subset(original) {
            return Err(invalid("Indexed rewrite lacks its exact original segment ownership"));
        }
        for fragment in fragments.iter() {
            if ownership.insert(fragment, *uuid).is_some() {
                return Err(invalid("Indexed rewrite repeats an original fragment owner"));
            }
        }
    }
    let mut used = HashSet::new();
    let mut result = Vec::with_capacity(groups.len());
    for group in groups {
        let first = group.first().ok_or_else(|| invalid("Indexed rewrite contains an empty original group"))?;
        let index = ownership.get(first).copied();
        for fragment in group {
            if !original.contains(*fragment) || !used.insert(*fragment)
                || ownership.get(fragment).copied() != index
            {
                return Err(invalid("Indexed rewrite mixes its original covered or residual groups"));
            }
        }
        result.push(index);
    }
    Ok(result)
}

// Carry only the original segment's owned coverage forward. A residual
// group gets a new physical address range but never an index claim.
pub(super) fn exact_rewritten_scalar_coverage(
    original: &roaring::RoaringBitmap,
    contributors: &[(uuid::Uuid, roaring::RoaringBitmap)],
    old_high_water: u32,
    old_groups: &[Vec<u32>],
    new_groups: &[Vec<u32>],
) -> Result<Vec<(uuid::Uuid, roaring::RoaringBitmap)>> {
    if old_groups.len() != new_groups.len() || original.max().is_none_or(|id| id > old_high_water) {
        return Err(invalid("Indexed rewrite lacks exact fragment allocation"));
    }
    let owners = classify_scalar_rewrite_groups(original, contributors, old_groups)?;
    let mut assigned = roaring::RoaringBitmap::new();
    let mut coverage = contributors.to_vec();
    for ((old, new), owner) in old_groups.iter().zip(new_groups).zip(owners) {
        if new.is_empty() {
            return Err(invalid("Indexed rewrite cannot drop the whole original group"));
        }
        for id in new {
            if *id <= old_high_water || !assigned.insert(*id)
                || assigned.len() > super::index_query::MAX_QUERY_FRAGMENTS as u64
            {
                return Err(invalid("Indexed rewrite repeats or exceeds its exact destination scope"));
            }
        }
        if let Some(owner) = owner {
            let (_, bitmap) = coverage.iter_mut().find(|(id, _)| *id == owner)
                .ok_or_else(|| invalid("Indexed rewrite lost its original segment"))?;
            for id in old { bitmap.remove(*id); }
            for id in new { bitmap.insert(*id); }
        }
    }
    Ok(coverage)
}

#[cfg(test)]
mod scalar_rewrite_scope_tests {
    use super::*;

    #[test]
    fn transfers_coverage_only_from_the_original_owner_after_allocation() {
        let original = [0, 1, 2, 3, 4].into_iter().collect();
        let first = uuid::Uuid::from_u128(11);
        let second = uuid::Uuid::from_u128(12);
        let indexed = [(first, [0, 1].into_iter().collect()), (second, [2].into_iter().collect())];
        let old = [vec![0], vec![3, 4]];
        assert_eq!(exact_rewritten_scalar_coverage(&original, &indexed, 4, &old,
            &[vec![5, 6], vec![7]]).unwrap(),
            vec![(first, [1, 5, 6].into_iter().collect()), (second, [2].into_iter().collect())]);
        for new in [[vec![4], vec![6]], [vec![5], vec![5]], [vec![5], vec![]]] {
            assert!(exact_rewritten_scalar_coverage(&original, &indexed, 4, &old, &new).is_err());
        }
    }

    #[test]
    fn preserves_original_index_and_residual_groups_without_inferring_new_coverage() {
        let original = [0, 1, 2, 3, 4].into_iter().collect();
        let first = uuid::Uuid::from_u128(11);
        let second = uuid::Uuid::from_u128(12);
        let indexed = [(first, [0, 1].into_iter().collect()), (second, [2].into_iter().collect())];
        assert_eq!(classify_scalar_rewrite_groups(&original, &indexed, &[vec![0, 1], vec![3, 4]]).unwrap(),
            vec![Some(first), None]);
        for groups in [vec![vec![0, 3]], vec![vec![1, 2]], vec![vec![3, 5]], vec![vec![3], vec![3]]] {
            assert!(classify_scalar_rewrite_groups(&original, &indexed, &groups).is_err());
        }
        assert!(classify_scalar_rewrite_groups(&original,
            &[(first, [0, 1].into_iter().collect()), (second, [1, 2].into_iter().collect())],
            &[vec![0, 1]]).is_err());
        let uneven = [0, 1, 2, 3, 4, 65_535].into_iter().collect();
        assert_eq!(classify_scalar_rewrite_groups(&uneven, &indexed, &[vec![2], vec![65_535]]).unwrap(),
            vec![Some(second), None]);
        assert!(classify_scalar_rewrite_groups(&original, &indexed, &[vec![]]).is_err());
        assert!(classify_scalar_rewrite_groups(&original, &indexed, &[vec![0, 0]]).is_err());
    }
}

/// The private plan retains the original admitted scope, not merely a version number.
pub(crate) struct OrdinaryCompactionPlan {
    authority: SnapshotAuthority,
    source_hash: [u8; 32],
    indexed_contributor: Option<uuid::Uuid>,
    indexed_segments: Vec<uuid::Uuid>,
    sdk: CompactionPlan,
    descriptor: OrdinaryCompactionDescriptor,
}

impl OrdinaryCompactionPlan {
    pub(crate) fn task_count(&self) -> usize { self.sdk.num_tasks() }
    pub(crate) fn descriptor(&self) -> &OrdinaryCompactionDescriptor { &self.descriptor }
}

/// Exact locally closed output. This is not a destination/provider receipt.
pub(crate) struct OrdinaryRewriteObject {
    relative: String,
    sha256: [u8; 32],
    local: ExactObject,
}
impl OrdinaryRewriteObject {
    pub(crate) fn relative(&self) -> &str { &self.relative }
    pub(crate) fn size(&self) -> u64 { self.local.size() }
    pub(crate) fn sha256(&self) -> [u8; 32] { self.sha256 }

    /// The caller must check the complete bytes and destination's independent
    /// receipt before joining the final publication. No full-file allocation.
    pub(crate) async fn range_chunks(&self, range: std::ops::Range<u64>)
            -> Result<BoxStream<'static, object_store::Result<bytes::Bytes>>> {
        Ok(self.local.stream_range(range, TRANSFER_CHUNK).await?)
    }
    pub(crate) async fn chunks(&self) -> Result<BoxStream<'static, object_store::Result<bytes::Bytes>>> {
        Ok(self.local.stream_range(0..self.local.size(), TRANSFER_CHUNK).await?)
    }
}

/// One original planned task and the actual outputs owned by its isolated stage.
pub(crate) struct OrdinaryRewriteStage {
    stage_anchor: [u8; 32],
    ordinal: usize,
    attempt: uuid::Uuid,
    result: RewriteResult,
    outputs: Vec<OrdinaryRewriteObject>,
    owner: Arc<GeneratedStageStore>,
    output_files: usize,
    output_bytes: u64,
}
impl OrdinaryRewriteStage {
    pub(crate) fn outputs(&self) -> &[OrdinaryRewriteObject] { &self.outputs }
    pub(crate) fn attempt(&self) -> uuid::Uuid { self.attempt }
    pub(crate) fn ordinal(&self) -> usize { self.ordinal }

    /// One official SDK transaction protobuf as an immutable stage result, NOT
    /// a published transaction. The original maintenance attempt owns the
    /// result file and all data files in its existing physical receipt journal;
    /// its tag is the original exact plan/group anchor.
    pub(crate) fn freeze_result(&self, metadata_budget: u64) -> Result<Vec<u8>> {
        let metadata = stage_transaction(self.result.read_version, self.attempt, self.stage_anchor,
            &self.result.original_fragments, &self.result.new_fragments);
        let proto = pb::Transaction::try_from(&metadata)?;
        let size = proto.encoded_len() as u64;
        let total = self.outputs.iter().try_fold(size, |bytes, file| bytes.checked_add(file.size()))
            .ok_or_else(|| invalid("Ordinary stage result size overflow"))?;
        if size == 0 || size > metadata_budget || metadata_budget > METADATA_BUDGET
            || self.outputs.len() >= self.output_files || total > self.output_bytes {
            return Err(invalid("Ordinary stage result and data exceed the original admitted grant"));
        }
        Ok(proto.encode_to_vec())
    }

    /// Local cleanup only, after the caller finishes with its original outputs.
    pub(crate) fn retire(&mut self) -> Result<()> {
        // Each local receipt keeps exactly one Arc; an outstanding transfer
        // holds an additional owner. Never retire while it can still read.
        if Arc::strong_count(&self.owner) != self.outputs.len() + 1 {
            return Err(invalid("Ordinary rewrite transfers have not joined"));
        }
        self.owner.retire().map_err(invalid)?;
        self.outputs.clear();
        Ok(())
    }
}

/// Typed private result reopened from the original verified physical object
/// receipts after the Worker has joined. A fresh local SDK admission owns it;
/// no previously allocated read/session authority is transferred across processes.
pub(crate) struct ReopenedOrdinaryRewriteStage {
    authority: SnapshotAuthority,
    source_hash: [u8; 32],
    plan_sha256: [u8; 32],
    ordinal: usize,
    attempt: uuid::Uuid,
    group: RewriteGroup,
    data: Vec<ReopenedRewriteMember>,
}

#[derive(Clone)]
struct ReopenedRewriteMember {
    relative: String,
    file: ExactObject,
    sha256: [u8; 32],
}

#[derive(Clone)]
pub(super) struct ClosedRewriteDataMember {
    pub(super) relative: String,
    pub(super) bytes: u64,
    pub(super) sha256: [u8; 32],
}


/// The host supplies exact original versioned objects from one settled Worker
/// issuance. Provider digests are the original recorded readback, not a listing.
#[derive(Clone)]
pub(crate) struct OrdinaryRewriteReceipt {
    pub(crate) ordinal: usize,
    pub(crate) attempt: uuid::Uuid,
    pub(crate) result: ExactObject,
    pub(crate) result_sha256: [u8; 32],
    pub(crate) data: Vec<(ExactObject, [u8; 32])>,
    pub(crate) output_files: usize,
    pub(crate) output_bytes: u64,
}

/// Exact dependency selection observed by an independent SDK read owner.
/// No provider or catalog write authority; the host maps these paths back to
/// its original accepted and verified maintenance object receipts.
pub(crate) struct ObservedOrdinaryCompaction {
    pub(crate) version: u64,
    pub(crate) rows: u64,
    pub(crate) source_manifest_sha256: [u8; 32],
    pub(crate) schema_sha256: [u8; 32],
    pub(crate) manifest_sha256: [u8; 32],
    pub(crate) transaction_sha256: [u8; 32],
    pub(crate) retained: Vec<ObservedOrdinaryMember>,
    pub(crate) generated: Vec<ObservedOrdinaryMember>,
}

pub(crate) struct ObservedOrdinaryMember {
    pub(crate) relative_path: String,
    pub(crate) bytes: u64,
}

/// Immutable non-public metadata path. The host reserves it along with the
/// generated data objects; it is not in the SDK's publication namespace.
pub(crate) fn ordinary_rewrite_result_relative(attempt: uuid::Uuid) -> String {
    format!("_pangrova/maintenance/{}.rewrite", attempt.hyphenated())
}

fn stage_transaction(version: u64, attempt: uuid::Uuid, original_stage: [u8; 32],
        old: &[Fragment], new: &[Fragment]) -> Transaction {
    TransactionBuilder::new(version, Operation::Rewrite {
        groups: vec![RewriteGroup { old_fragments: old.to_vec(), new_fragments: new.to_vec() }],
        rewritten_indices: vec![], frag_reuse_index: None,
    }).uuid(attempt.hyphenated().to_string())
        .tag(Some(crate::write::write_identity::hex_digest(&original_stage)))
        .build()
}

fn data_files(fragments: &[Fragment], file_limit: u64) -> Result<BTreeMap<String, u64>> {
    let mut expected = BTreeMap::new();
    for fragment in fragments {
        for file in &fragment.files {
            let path = Path::parse(&file.path)?;
            if path.as_ref() != file.path || path.as_ref().contains('/') || !path.as_ref().ends_with(".lance") {
                return Err(invalid("SDK rewrite returned an unallocated data file"));
            }
            let length = file.file_size_bytes.get().map(|length| length.get())
                .ok_or_else(|| invalid("SDK rewrite returned an unmeasured data file"))?;
            if length > file_limit {
                return Err(invalid("SDK rewrite output exceeds its original planned file limit"));
            }
            if expected.insert(format!("data/{}", path.as_ref()), length).is_some() {
                return Err(invalid("SDK rewrite repeated an output data file"));
            }
        }
    }
    Ok(expected)
}

pub(super) async fn exact_digest(object: &ExactObject) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    let mut chunks = object.stream_range(0..object.size(), TRANSFER_CHUNK).await?;
    let mut observed = 0u64;
    while let Some(bytes) = chunks.try_next().await? {
        observed = observed.checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid("Rewrite file size overflow"))?;
        digest.update(bytes);
    }
    if observed != object.size() { return Err(invalid("Closed rewrite output is incomplete")); }
    Ok(digest.finalize().into())
}

fn require_options(options: &CompactionOptions, row_budget: u64, memory_budget: usize) -> Result<()> {
    let bounded_rows = |rows: usize| rows > 0 && (rows as u64) <= row_budget;
    let memory = options.io_buffer_size.zip(options.data_cache_bytes)
        .and_then(|(io, cache)| io.checked_add(cache));
    if options.scope != CompactionScope::RewriteFragments
        || options.compaction_mode != Some(CompactionMode::Reencode)
        || !options.materialize_deletions || !options.materialize_deletions_threshold.is_finite()
        || options.defer_index_remap
        || options.max_data_files_per_fragment.is_some() || options.transaction_properties.is_some()
        || options.num_threads != Some(1)
        || !bounded_rows(options.target_rows_per_fragment)
        || !bounded_rows(options.max_rows_per_group)
        || !options.batch_size.is_some_and(bounded_rows)
        || !options.max_source_rows.is_some_and(bounded_rows)
        || !options.max_source_fragments.is_some_and(|count| count > 0 && count <= MAX_RECEIPTS)
        || !options.max_source_bytes.is_some_and(|count| count > 0)
        || options.source_budget_mode != SourceBudgetMode::Hard
        || !memory.is_some_and(|bytes| bytes > 0 && bytes <= memory_budget as u64)
        || !options.max_bytes_per_file.is_some_and(|bytes| bytes > 0)
        || !matches!(options.data_storage_version, None | Some(LanceFileVersion::V2_0))
    {
        return Err(invalid("Ordinary rewrite requires bounded V2.0 reencode options"));
    }
    Ok(())
}

/// Digest the SDK's ordered logical row identity and lineage, streaming row
/// sequence IDs and versions from bounded inline metadata. Compare visible
/// originals against compacted outputs; no materialized full-table row set.
fn lineage(fragments: &[Fragment], version: u64, high_water: u64, budget: u64)
        -> Result<(u64, [u8; 32])> {
    let mut hash = Sha256::new();
    let count = visit_inline_lineage(fragments, version, high_water, budget, |_, _, id, first, last| {
        hash.update(id.to_be_bytes());
        hash.update(first.to_be_bytes());
        hash.update(last.to_be_bytes());
        Ok(())
    })?;
    Ok((count, hash.finalize().into()))
}

// First indexed rewrite proof preserves every visible row and both original
// version markers. The bounded map is not used by ordinary unindexed rewrite.
#[derive(Clone, Copy)]
struct IndexedRewriteRow {
    stable_id: u64,
    address: u64,
    created: u64,
    updated: u64,
}

// Build a remap input from the immutable manifest fragments, never from
// index output or positions supplied by a worker. Deletions are excluded
// until the index transaction speaks an explicit tombstone contract.
fn indexed_rewrite_rows(fragments: &[Fragment], version: u64, next_row_id: u64,
    metadata_budget: u64, row_budget: usize,
) -> Result<Vec<IndexedRewriteRow>> {
    if fragments.is_empty() || fragments.len() > super::index_query::MAX_QUERY_FRAGMENTS
        || fragments.iter().any(|fragment| fragment.deletion_file.is_some())
    {
        return Err(invalid("Indexed rewrite needs bounded whole, undeleted fragments"));
    }
    let limit = row_budget.min(super::index_query::MAX_QUERY_ROWS as usize);
    let mut rows = Vec::new();
    visit_inline_lineage(fragments, version, next_row_id, metadata_budget,
        |fragment, offset, stable_id, created, updated| {
            if rows.len() >= limit {
                return Err(invalid("Indexed rewrite exceeds its exact row proof budget"));
            }
            let fragment = u32::try_from(fragment).map_err(|_| invalid("Indexed rewrite fragment ID overflow"))?;
            rows.push(IndexedRewriteRow {
                stable_id, address: (u64::from(fragment) << 32) | u64::from(offset), created, updated,
            });
            Ok(())
        })?;
    Ok(rows)
}

#[cfg(test)]
#[test]
fn indexed_rewrite_rejects_unproven_fragment_lineage() {
    assert!(indexed_rewrite_rows(&[], 3, 10, 4096, 2).is_err());
    let no_lineage = Fragment::new(1).with_physical_rows(1);
    assert!(indexed_rewrite_rows(&[no_lineage], 3, 10, 4096, 2).is_err());
}

#[cfg(test)]
#[test]
fn official_inline_lineage_proves_exact_address_transforms() {
    use lance_table::format::{DataFile, RowDatasetVersionMeta, RowIdMeta};
    use lance_table::rowids::{write_row_ids, RowIdSequence, version::RowDatasetVersionSequence};
    fn fragment(id: u64, stable_ids: &[u64], updated: &[u64]) -> Fragment {
        let mut fragment = Fragment::new(id).with_physical_rows(stable_ids.len());
        fragment.files.push(DataFile::new(&format!("fragment-{id}.lance"), vec![0], vec![0],
            ConcreteFileVersion::V2_0, std::num::NonZeroU64::new(32), None));
        let sequence = RowIdSequence::try_from_iter(stable_ids.iter().copied()).unwrap();
        fragment.row_id_meta = Some(RowIdMeta::Inline(write_row_ids(&sequence).into()));
        fragment.created_at_version_meta = Some(RowDatasetVersionMeta::from_sequence(
            &RowDatasetVersionSequence::from_uniform_row_count(stable_ids.len() as u64, 2)).unwrap());
        fragment.last_updated_at_version_meta = Some(RowDatasetVersionMeta::from_sequence(
            &RowDatasetVersionSequence::from_versions(updated)).unwrap());
        fragment
    }

    let old = [fragment(1, &[4, 9], &[2, 3])];
    let new = [fragment(7, &[9], &[3]), fragment(8, &[4], &[2])];
    let original = indexed_rewrite_rows(&old, 3, 10, 4096, 2).unwrap();
    let rewritten = indexed_rewrite_rows(&new, 3, 10, 4096, 2).unwrap();
    assert_eq!(exact_indexed_row_moves(&original, &rewritten, 6, 2).unwrap(),
        vec![(1u64 << 32, 8u64 << 32), ((1u64 << 32) + 1, 7u64 << 32)]);
    assert!(indexed_rewrite_rows(&old, 3, 10, 4096, 1).is_err());
    assert!(indexed_rewrite_rows(&old, 3, 10, 1, 2).is_err());
    let stale = indexed_rewrite_rows(
        &[fragment(7, &[9], &[2]), fragment(8, &[4], &[2])], 3, 10, 4096, 2).unwrap();
    assert!(exact_indexed_row_moves(&original, &stale, 6, 2).is_err());
}

fn exact_indexed_row_moves(old: &[IndexedRewriteRow], new: &[IndexedRewriteRow], old_high_water: u32,
    rows_bound: usize) -> Result<Vec<(u64, u64)>> {
    if old.is_empty() || old.len() != new.len()
        || new.len() > rows_bound.min(super::index_query::MAX_QUERY_ROWS as usize)
    {
        return Err(invalid("Indexed rewrite row moves exceed their original exact population"));
    }
    let mut destination = HashMap::with_capacity(new.len());
    let mut addresses = HashSet::with_capacity(new.len());
    for row in new {
        if (row.address >> 32) as u32 <= old_high_water || !addresses.insert(row.address)
            || destination.insert(row.stable_id, *row).is_some() || row.created > row.updated
        {
            return Err(invalid("Indexed rewrite has a stale or duplicate destination row"));
        }
    }
    let mut result = Vec::with_capacity(old.len());
    let mut originals = HashSet::with_capacity(old.len());
    for original in old {
        let target = destination.remove(&original.stable_id)
            .ok_or_else(|| invalid("Indexed rewrite changed its exact stable identity population"))?;
        if (original.address >> 32) as u32 > old_high_water || !originals.insert(original.address)
            || (original.created, original.updated) != (target.created, target.updated)
        {
            return Err(invalid("Indexed rewrite changed original row placement or lineage"));
        }
        result.push((original.address, target.address));
    }
    result.sort_unstable();
    Ok(result)
}

#[cfg(test)]
#[test]
fn indexed_rewrite_translates_exact_stable_rows_even_if_physical_order_changes() {
    let first = IndexedRewriteRow { stable_id: 9, address: 1u64 << 32, created: 2, updated: 3 };
    let second = IndexedRewriteRow { stable_id: 4, address: (1u64 << 32) + 1, created: 2, updated: 2 };
    let moved_first = IndexedRewriteRow { address: (7u64 << 32) + 1, ..first };
    let moved_second = IndexedRewriteRow { address: 7u64 << 32, ..second };
    let moves = exact_indexed_row_moves(&[second, first], &[moved_second, moved_first], 6, 2).unwrap();
    assert_eq!(moves, vec![(first.address, moved_first.address), (second.address, moved_second.address)]);
    // This is the official SDK address domain, not the stable row-ID domain.
    // The untouched row represents a residual fragment outside the rewrite.
    let remap = lance_core::utils::row_addr_remap::RowAddrRemap::direct(
        moves.into_iter().map(|(from, to)| (from, Some(to))).collect(),
    );
    let residual = 4u64 << 32;
    let mut rows = [Some(first.address), Some(residual), Some(second.address), None];
    remap.remap_in_place(&mut rows);
    assert_eq!(rows, [Some(moved_first.address), Some(residual), Some(moved_second.address), None]);
    assert!(exact_indexed_row_moves(&[first, second], &[moved_first, moved_first], 6, 2).is_err());
    assert!(exact_indexed_row_moves(&[first, second], &[moved_first,
        IndexedRewriteRow { updated: 4, ..moved_second }], 6, 2).is_err());
    assert!(exact_indexed_row_moves(&[first, second], &[moved_first, moved_second], 7, 2).is_err());
    assert!(exact_indexed_row_moves(&[first, second], &[moved_first, moved_second], 6, 1).is_err());
}

/// Internal proof for exactly one SDK BTree remap and one approved rewrite
/// group. It is not a publication grant and carries no provider write access.
pub(super) struct IndexedBTreeRewriteProof {
    pub(super) original_index: uuid::Uuid,
    pub(super) source_sha256: [u8; 32],
    pub(super) plan_sha256: [u8; 32],
    pub(super) attempt: uuid::Uuid,
    pub(super) data_members: Vec<ClosedRewriteDataMember>,
    pub(super) group: RewriteGroup,
    pub(super) remap: lance_core::utils::row_addr_remap::RowAddrRemap,
    pub(super) rewritten_files: Vec<ExactObject>,
}

impl SnapshotReadSession {
    // Kept private until the native remap stage and original receipt owner
    // can consume the same proof through a single publish transaction.
    #[allow(dead_code)]
    pub(super) fn prove_btree_rewrite_group(
        &self, original: &IndexMetadata, plan: &OrdinaryCompactionPlan, reopened: &ReopenedOrdinaryRewriteStage,
    ) -> Result<IndexedBTreeRewriteProof> {
        // The initial profile remaps one bounded group, not an arbitrary
        // subset of a wider elected plan. Existing reopened DATA receipts
        // already verify source, digest, attempt and original object ownership.
        if plan.indexed_contributor != Some(original.uuid) {
            return Err(invalid("Indexed compaction contributor differs from the original plan"));
        }
        let (groups, _) = self.original_rewrite_groups(plan, std::slice::from_ref(reopened))?;
        let [mut group]: [RewriteGroup; 1] = groups.try_into()
            .map_err(|_| invalid("Indexed compaction requires one complete elected rewrite group"))?;
        let coverage = original.fragment_bitmap.as_ref()
            .ok_or_else(|| invalid("Indexed compaction requires original BTree coverage"))?;
        let merge = plan.indexed_segments.len() == 3;
        if merge && group.old_fragments.as_slice() != self.manifest.fragments.as_slice() {
            return Err(invalid("Atomic BTree consolidation must replace the entire planned source"));
        }
        if original.uuid.is_nil() || !original.results_are_row_addrs()
            || !original.supports_eager_remap() || !original.covering_fields.is_empty()
            || original.fields.len() != 1 || original.clustering_id.is_some() || original.base_id.is_some()
            || self.manifest.index_section.is_none() || !self.manifest.uses_stable_row_ids()
            || group.old_fragments.is_empty() || group.new_fragments.is_empty()
            || group.old_fragments.iter().any(|fragment| u32::try_from(fragment.id).ok()
                .is_none_or(|id| !merge && !coverage.contains(id))
                || !self.manifest.fragments.iter().any(|accepted| accepted == fragment))
        {
            return Err(invalid("Indexed compaction differs from its exact original SDK BTree group"));
        }
        let high_water = self.manifest.max_fragment_id().and_then(|id| u32::try_from(id).ok())
            .ok_or_else(|| invalid("Indexed compaction lacks a bounded original fragment high-water"))?;
        for (offset, new) in group.new_fragments.iter_mut().enumerate() {
            if new.id != 0 {
                return Err(invalid("Indexed compaction received an already allocated output fragment"));
            }
            new.id = u64::from(high_water) + 1 + offset as u64;
        }
        let row_budget = usize::try_from(self.row_budget.min(super::index_query::MAX_QUERY_ROWS))
            .map_err(|_| invalid("Indexed compaction exceeds its original row proof grant"))?;
        let old = indexed_rewrite_rows(&group.old_fragments, self.manifest.version,
            self.manifest.next_row_id, self.metadata_budget, row_budget)?;
        let new = indexed_rewrite_rows(&group.new_fragments, self.manifest.version,
            self.manifest.next_row_id, self.metadata_budget, row_budget)?;
        let moves = exact_indexed_row_moves(&old, &new, high_water, row_budget)?;
        let remap = lance_core::utils::row_addr_remap::RowAddrRemap::direct(
            moves.into_iter().map(|(from, to)| (from, Some(to))).collect(),
        );
        Ok(IndexedBTreeRewriteProof {
            original_index: original.uuid, source_sha256: self.manifest_sha256,
            plan_sha256: reopened.plan_sha256, attempt: reopened.attempt,
            data_members: reopened.data.iter().map(|member| ClosedRewriteDataMember {
                relative: member.relative.clone(), bytes: member.file.size(), sha256: member.sha256,
            }).collect(), group, remap,
            rewritten_files: reopened.data.iter().map(|member| member.file.clone()).collect(),
        })
    }
}

impl SnapshotReadSession {
    fn require_rewrite_source(&self) -> Result<()> {
        self.require_complete_mutation_scope()?;
        if self.manifest.data_storage_format.lance_file_format() != ConcreteFileVersion::V2_0
            || self.manifest.fragments.is_empty()
            || !self.manifest_inline_visibility
        {
            return Err(invalid("Rewrite requires existing ordinary V2.0 and inline visibility scope"));
        }
        // Validate every selected original fragment's inline lineage and flags
        // before using official planner metadata. The existing source admission
        // is bounded by its original manifest and physical-row grant.
        lineage(&self.manifest.fragments, self.manifest.version,
            self.manifest.next_row_id, self.metadata_budget)?;
        Ok(())
    }

    /// Validate the first indexed lane separately; ordinary rewrite still
    /// rejects any indexed snapshot. Do not infer coverage or dependencies
    /// from an index name or SDK directory listing.
    #[allow(dead_code)]
    pub(super) async fn require_indexed_btree_rewrite_source(
        &self, owner: uuid::Uuid,
    ) -> Result<Vec<uuid::Uuid>> {
        let max_fragments = super::index_query::MAX_QUERY_FRAGMENTS;
        if owner.is_nil() || self.manifest.index_section.is_none() || self.manifest.has_managed_blobs()
            || self.manifest.branch.is_some() || !self.manifest.base_paths.is_empty()
            || !self.manifest.uses_stable_row_ids() || !self.manifest_inline_visibility
            || self.manifest.data_storage_format.lance_file_format() != ConcreteFileVersion::V2_0
            || self.manifest.fragments.is_empty() || self.manifest.fragments.len() > max_fragments
        {
            return Err(invalid("Indexed rewrite requires one bounded stable exact V2.0 source"));
        }
        let row_bound = self.row_budget.min(super::index_query::MAX_QUERY_ROWS);
        let rows = indexed_rewrite_rows(&self.manifest.fragments, self.manifest.version,
            self.manifest.next_row_id, self.metadata_budget, row_bound as usize)?;
        if rows.iter().map(|row| row.stable_id).collect::<HashSet<_>>().len() != rows.len() {
            return Err(invalid("Indexed source repeats a stable row identity across fragments"));
        }
        let mut required = HashSet::new();
        let mut fragments = roaring::RoaringBitmap::new();
        for fragment in self.manifest.fragments.iter() {
            let id = u32::try_from(fragment.id).map_err(|_| invalid("Indexed source fragment ID overflow"))?;
            if !fragments.insert(id) {
                return Err(invalid("Indexed source repeats a physical fragment identity"));
            }
            for file in &fragment.files {
                let object = self.objects.file(&self.manifest, file)?;
                if !required.insert((file.base_id, object.location().clone())) {
                    return Err(invalid("Indexed source repeats a physical file receipt"));
                }
            }
        }
        let page = self.index_inventory_page(self.manifest_sha256, 0, max_fragments).await?;
        let source = page.segments.iter().find(|index| index.uuid == owner)
            .ok_or_else(|| invalid("Indexed source lacks its original BTree contributor"))?;
        let mut index_ids = HashSet::new();
        let mut covered = roaring::RoaringBitmap::new();
        if page.next_offset.is_some() {
            return Err(invalid("Indexed source exceeds bounded exact index inventory"));
        }
        for index in page.segments {
            if index.uuid.is_nil() || !index_ids.insert(index.uuid) || index.name != source.name
                || index.index_details.as_ref().is_none_or(|details|
                    details.to_msg::<lance_index::pbold::BTreeIndexDetails>().is_err())
                || index.fields.len() != 1 || index.fields != source.fields || !index.covering_fields.is_empty()
                || !index.results_are_row_addrs() || !index.supports_eager_remap()
                || index.base_id.is_some() || index.clustering_id.is_some()
            {
                return Err(invalid("Indexed source contains unsupported or unrelated index metadata"));
            }
            let coverage = index.fragment_bitmap.as_ref().filter(|bitmap| !bitmap.is_empty())
                .ok_or_else(|| invalid("Indexed source has unknown or empty physical coverage"))?;
            if !coverage.is_subset(&fragments) || !covered.is_disjoint(coverage) {
                return Err(invalid("Indexed source has overlapping or foreign physical coverage"));
            }
            covered |= coverage;
            let files = index.files.as_ref().filter(|files| !files.is_empty() && files.len() <= max_fragments)
                .ok_or_else(|| invalid("Indexed source lacks its bounded SDK file inventory"))?;
            for file in files {
                let path = self.objects.index_file_path(&self.manifest, index, file)?;
                let object = self.objects.require(index.base_id, &path)?;
                if file.size_bytes == 0 || object.size() != file.size_bytes
                    || !required.insert((index.base_id, path))
                {
                    return Err(invalid("Indexed source repeats or differs from original index member receipts"));
                }
            }
        }
        if required.len() != self.objects.receipts.len() || required.len() >= MAX_PARTITION_REQUIREMENTS
            || self.objects.receipts.keys().any(|key| !required.contains(key))
        {
            return Err(invalid("Indexed source lacks its exact original DATA and INDEX closure"));
        }
        let mut segments = index_ids.into_iter().collect::<Vec<_>>();
        segments.sort_unstable();
        if !matches!(segments.len(), 1 | 3) || segments.first() != Some(&owner) || covered != fragments {
            return Err(invalid("BTree compaction requires its canonical anchor and full original coverage"));
        }
        Ok(segments)
    }

    async fn rewrite_dataset(&self, owner: Arc<dyn ObjectStore>, consolidate: bool) -> Result<Dataset> {
        // The SDK's default planner preserves each scalar segment boundary. Only a verified
        // all-or-nothing replacement may plan and rewrite DATA without those boundaries.
        // Publication and observation always use the untouched original index inventory.
        let mut projection = self.manifest.clone();
        if consolidate {
            projection.index_section = None;
        }
        let base = self.objects.root(None)?.clone();
        let resolver = Arc::new(CatalogReadResolver::new(base.clone(), ManifestLocation {
            version: self.manifest.version, path: self.manifest_object.location().clone(),
            size: Some(self.manifest_object.size()), naming_scheme: ManifestNamingScheme::V1,
            e_tag: None, identity: Some(self.membership.id().to_owned()), last_modified: None,
        }));
        let dataset = DatasetBuilder::load_by_uri(
            Arc::new(Session::new(0, self.metadata_budget as usize, Default::default())),
            Some(projection), Some(FileReaderOptions::default()),
            "pangrova-exact://selected/".to_owned(), Some(self.manifest.version),
            Arc::new(crate::storage::sdk::scoped_lance_store(owner)), base, resolver, None, None,
        ).await?;
        if dataset.version_id() != self.manifest.version || dataset.manifest().tag != self.manifest.tag {
            return Err(invalid("SDK rewrite differs from exact original snapshot"));
        }
        Ok(dataset)
    }

    pub(crate) async fn plan_ordinary_compaction(&self, options: &CompactionOptions)
            -> Result<OrdinaryCompactionPlan> {
        self.require_rewrite_source()?;
        self.plan_exact_compaction(options, Vec::new()).await
    }

    /// Separate private planner for a scoped, physically indexed source.
    /// This is not reachable through ordinary planning or its restart RPC.
    #[allow(dead_code)]
    pub(super) async fn plan_indexed_btree_compaction(
        &self, options: &CompactionOptions, contributor: uuid::Uuid,
    ) -> Result<OrdinaryCompactionPlan> {
        let segments = self.require_indexed_btree_rewrite_source(contributor).await?;
        self.plan_exact_compaction(options, segments).await
    }

    /// Native half of the recorded single-contributor contract. The caller must verify the
    /// exact receipt digest and qualified Worker role before opening this selected snapshot.
    pub(crate) async fn plan_recorded_btree_compaction(
        &self, options: &CompactionOptions, contributor: uuid::Uuid, field_id: i32,
    ) -> Result<OrdinaryCompactionPlan> {
        if contributor.is_nil() || field_id < 0 {
            return Err(invalid("Recorded BTree rewrite requires the original stable column and contributor"));
        }
        let page = self.index_inventory_page(self.manifest_sha256, 0, super::index_query::MAX_QUERY_FRAGMENTS).await?;
        if page.next_offset.is_some() || page.segments.is_empty()
            || page.segments.iter().any(|index| index.fields.as_slice() != [field_id])
        {
            return Err(invalid("Recorded BTree rewrite differs from its original exact field and coverage"));
        }
        // This also validates that the bitmap names exactly the original live fragments and that every
        // selected DATA and INDEX object has its frozen provider receipt.
        self.plan_indexed_btree_compaction(options, contributor).await
    }

    async fn plan_exact_compaction(
        &self, options: &CompactionOptions, indexed_segments: Vec<uuid::Uuid>,
    ) -> Result<OrdinaryCompactionPlan> {
        let indexed_contributor = indexed_segments.first().copied();
        let consolidate = indexed_segments.len() == 3;
        require_options(options, self.row_budget, self.decoded_budget)?;
        self.manifest_object.verify().await?;
        let mut sources = self.objects.receipts.values()
            .map(|object| (object.location().clone(), object.clone())).collect::<HashMap<_, _>>();
        sources.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        let owner = Arc::new(ExactReadOnlyStore::with_inventory(sources, self.metadata_budget)?);
        let dataset = self.rewrite_dataset(owner, consolidate).await?;
        let planned = DefaultCompactionPlanner::new(options.clone())?.plan_with_budget(&dataset).await?;
        // A hard source cap can leave eligible work but no admissible group.
        // Do not seal that result as an idle run; keep any usable ordered prefix.
        if planned.plan.num_tasks() == 0 && planned.source_budget.is_blocked() {
            return Err(invalid("Ordinary compaction first eligible group exceeds its hard source budget"));
        }
        let sdk = planned.plan;
        // A fully compacted single fragment can legitimately have no SDK task.
        // Keep the qualified index in the descriptor. No stage or remap is issued.
        let idle = !consolidate && self.manifest.fragments.len() == 1 && sdk.num_tasks() == 0;
        if indexed_contributor.is_some() && !idle && (sdk.num_tasks() != 1 || (consolidate
            && sdk.tasks[0].fragments.as_slice() != self.manifest.fragments.as_slice()))
        {
            return Err(invalid("BTree replacement requires one SDK group covering all merged segments"));
        }
        require_options(sdk.options(), self.row_budget, self.decoded_budget)?;
        if sdk.read_version() != self.manifest.version {
            return Err(invalid("SDK plan differs from its accepted source version"));
        }
        let mut descriptor = DescriptorBuilder::new(self.manifest.version, self.manifest_sha256,
            self.membership.id(), sdk.options(), self.metadata_budget)?;
        if let Some(contributor) = indexed_contributor {
            descriptor = descriptor.for_indexed_contributor(contributor)?;
        }
        let mut selected = HashSet::new();
        for task in sdk.compaction_tasks() {
            let facts = self.require_planned_rewrite(&task)?;
            descriptor.push(&task, facts)?;
            for fragment in &task.task.fragments {
                if !selected.insert(fragment.id) { return Err(invalid("Repeated SDK rewrite source")); }
            }
        }
        Ok(OrdinaryCompactionPlan {
            authority: self.objects.authority.clone(), source_hash: self.manifest_sha256, indexed_contributor, indexed_segments, sdk,
            descriptor: descriptor.finish(),
        })
    }

    /// A new SDK admission alone does not replace the original durable plan.
    /// Reproduce exact options/tasks and receipt facts under the pinned SDK.
    pub(crate) async fn reopen_ordinary_compaction_plan(&self, options: &CompactionOptions,
            original: &OrdinaryCompactionDescriptor) -> Result<OrdinaryCompactionPlan> {
        let candidate = self.plan_ordinary_compaction(options).await?;
        if candidate.descriptor() != original {
            return Err(invalid("Reopened ordinary SDK plan differs from its original immutable descriptor"));
        }
        Ok(candidate)
    }

    /// Replan only the same qualified indexed cohort on restart. The plain
    /// ordinary restart path still never admits an indexed base.
    #[allow(dead_code)]
    pub(super) async fn reopen_indexed_btree_compaction_plan(
        &self, options: &CompactionOptions, original: &OrdinaryCompactionDescriptor,
    ) -> Result<OrdinaryCompactionPlan> {
        let contributor = original.indexed_contributor
            .ok_or_else(|| invalid("Indexed restart cannot reuse an ordinary rewrite descriptor"))?;
        let current = self.plan_indexed_btree_compaction(options, contributor).await?;
        if current.descriptor() != original {
            return Err(invalid("Indexed restart differs from its original exact SDK plan"));
        }
        Ok(current)
    }

    fn require_planned_rewrite(&self, task: &CompactionTask) -> Result<OriginalGroupFacts> {
        if task.read_version != self.manifest.version
            || task.task.kind != CompactionTaskKind::RewriteFragments || task.task.fragments.is_empty()
            || task.task.output_clustering_id.is_some() || !task.task.output_metadata.is_empty() {
            return Err(invalid("SDK plan is not an original ordinary rewrite group"));
        }
        let mut inventory = Sha256::new();
        inventory.update(b"pangrova.lance.ordinary-input-inventory.v1\0");
        inventory.update(self.manifest.version.to_be_bytes());
        inventory.update(self.manifest_sha256);
        hash_frame(&mut inventory, self.membership.id().as_bytes());
        let mut rows = 0u64;
        let mut bytes = 0u64;
        let mut files = HashSet::new();
        let mut ids = HashSet::new();
        for fragment in &task.task.fragments {
            if !ids.insert(fragment.id) || !self.manifest.fragments.iter().any(|original| original == fragment) {
                return Err(invalid("SDK rewrite group differs from original fragment metadata"));
            }
            inventory.update(fragment.id.to_be_bytes());
            inventory.update((fragment.files.len() as u64).to_be_bytes());
            rows = rows.checked_add(fragment.physical_rows
                .ok_or_else(|| invalid("Rewrite lacks physical row count"))? as u64)
                .ok_or_else(|| invalid("Rewrite input row count overflow"))?;
            for file in &fragment.files {
                let object = self.objects.file(&self.manifest, file)?;
                if !files.insert(object.location().clone()) {
                    return Err(invalid("Rewrite input carrier was selected twice"));
                }
                let original = object.original_metadata();
                hash_frame(&mut inventory, object.location().as_ref().as_bytes());
                inventory.update(object.size().to_be_bytes());
                if let Some(version) = original.version.as_ref() {
                    hash_frame(&mut inventory, b"provider-version");
                    hash_frame(&mut inventory, version.as_bytes());
                } else {
                    // The existing local SDK fixture may have only an exact
                    // ETag observation. It is not a production version/hash.
                    hash_frame(&mut inventory, b"local-observation");
                    hash_frame(&mut inventory, original.e_tag.as_ref()
                        .ok_or_else(|| invalid("Original file lacks its exact observation"))?.as_bytes());
                }
                bytes = bytes.checked_add(object.size()).ok_or_else(|| invalid("Rewrite input byte overflow"))?;
            }
        }
        if rows > self.row_budget || bytes > task.options.max_source_bytes.unwrap_or(0)
            || task.task.fragments.len() > task.options.max_source_fragments.unwrap_or(0) {
            return Err(invalid("Rewrite group exceeds original input grant"));
        }
        Ok(OriginalGroupFacts { inventory_sha256: inventory.finalize().into(),
            files: files.len() as u64, bytes, rows })
    }

    fn require_original_group(&self, plan: &OrdinaryCompactionPlan, ordinal: usize, task: &CompactionTask)
            -> Result<()> {
        let facts = self.require_planned_rewrite(task)?;
        let group = plan.descriptor.groups.get(ordinal).ok_or_else(|| invalid("Absent original plan descriptor"))?;
        if group.ordinal != ordinal as u64 || group.input_inventory_sha256 != facts.inventory_sha256
            || group.input_files != facts.files || group.input_bytes != facts.bytes || group.physical_rows != facts.rows {
            return Err(invalid("Original SDK group differs from its exact retained physical selection"));
        }
        Ok(())
    }

    pub(crate) async fn stage_ordinary_compaction(
        &self, plan: &OrdinaryCompactionPlan, ordinal: usize, attempt: uuid::Uuid,
        spill: &FsPath, output_files: usize, output_bytes: u64,
    ) -> Result<OrdinaryRewriteStage> {
        if plan.authority != self.objects.authority || plan.source_hash != self.manifest_sha256
            || attempt.is_nil() || output_files < 2 || output_files > MAX_STAGE_OUTPUTS || output_bytes == 0 {
            return Err(invalid("Rewrite requires its original plan and allocated attempt limits"));
        }
        let task = plan.sdk.compaction_tasks().nth(ordinal).ok_or_else(|| invalid("Absent planned rewrite task"))?;
        self.require_original_group(plan, ordinal, &task)?;
        if task.options.max_bytes_per_file.unwrap_or(0) as u64 > output_bytes {
            return Err(invalid("Rewrite output bound is below its original planned file limit"));
        }
        self.manifest_object.verify().await?;
        let mut sources = HashMap::new();
        for fragment in &task.task.fragments {
            for file in &fragment.files {
                let object = self.objects.file(&self.manifest, file)?;
                sources.insert(object.location().clone(), object.clone());
            }
        }
        sources.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        let selected = sources.keys().cloned().collect::<HashSet<_>>();
        let original = self.objects.receipts.values().map(|object| object.location().clone())
            .collect::<HashSet<_>>();
        let source = Arc::new(ExactReadOnlyStore::with_inventory(sources, self.metadata_budget)?);
        let output = GeneratedStageStore::new_rewrite(spill, output_bytes, output_files - 1).map_err(invalid)?;
        let owner = Arc::new(GeneratedStageOverlay::new(source.clone(), selected, original,
            self.objects.root(None)?.clone(), output.clone()));
        let dataset = self.rewrite_dataset(owner, plan.indexed_segments.len() == 3).await?;
        source.allow_data_reads();
        let result = task.execute(&dataset).await?;
        drop(dataset);
        // This first cohort reads one accepted ordinary carrier per fragment.
        // A locally generated result is not evidence that the original inputs
        // were actually consumed by the pinned SDK.
        for fragment in &task.task.fragments {
            for file in &fragment.files {
                let input = self.objects.file(&self.manifest, file)?;
                if !source.read_selected_bytes(input.location())? {
                    return Err(invalid("SDK rewrite did not read its original selected carrier"));
                }
            }
        }
        if result.read_version != self.manifest.version || result.original_fragments != task.task.fragments
            || result.repacked_files.is_some()
            || (plan.indexed_contributor.is_none() && result.row_addrs.is_some())
            || result.new_fragments.is_empty() || result.new_fragments.iter().any(|fragment|
                fragment.id != 0 || fragment.deletion_file.is_some()) {
            return Err(invalid("SDK staged an unexpected ordinary rewrite result"));
        }
        let before = lineage(&result.original_fragments, self.manifest.version,
            self.manifest.next_row_id, self.metadata_budget)?;
        let after = lineage(&result.new_fragments, self.manifest.version,
            self.manifest.next_row_id, self.metadata_budget)?;
        if before != after || before.0 == 0 {
            return Err(invalid("SDK rewrite changed visible stable row identity or lineage"));
        }
        let inventory = output.seal_rewrite()?;
        let mut expected = BTreeMap::new();
        for (relative, size) in data_files(&result.new_fragments, task.options.max_bytes_per_file.unwrap_or(0) as u64)? {
            let path = Path::from_iter(output.root().parts().chain(Path::parse(&relative)?.parts()));
            expected.insert(path, size);
        }
        if expected != inventory {
            return Err(invalid("SDK rewrite output closure differs from its isolated write ledger"));
        }
        let mut outputs = Vec::with_capacity(inventory.len());
        for (path, size) in inventory {
            let metadata = crate::table::control_metadata::observe(output.as_ref(), &path, None).await?;
            if metadata.size != size { return Err(invalid("Closed rewrite data file changed size")); }
            let local = ExactObject::new(output.clone(), metadata, TRANSFER_CHUNK)?;
            let sha256 = exact_digest(&local).await?;
            outputs.push(OrdinaryRewriteObject {
                relative: output.relative(&path)?, sha256, local,
            });
        }
        Ok(OrdinaryRewriteStage {
            stage_anchor: plan.descriptor.stage_anchor(ordinal)?, ordinal, attempt, result, outputs, owner: output,
            output_files, output_bytes,
        })
    }

    /// Reopen one original SDK stage result from its independent exact provider
    /// receipts and a fresh admitted source. The visible source is untouched.
    /// The caller, not this method, owns the durable issuance and drain proof.
    pub(crate) async fn reopen_ordinary_compaction_stage(&self, plan: &OrdinaryCompactionPlan,
            receipt: OrdinaryRewriteReceipt, metadata: &MetadataReadBudget)
            -> Result<ReopenedOrdinaryRewriteStage> {
        let task = plan.sdk.compaction_tasks().nth(receipt.ordinal)
            .ok_or_else(|| invalid("Absent planned rewrite task"))?;
        self.require_original_group(plan, receipt.ordinal, &task)?;
        let result_path = ordinary_rewrite_result_relative(receipt.attempt);
        let base = self.objects.root(None)?;
        let object_path = |relative: &str| -> Result<Path> {
            Ok(Path::from_iter(base.parts().chain(Path::parse(relative)?.parts())))
        };
        if plan.authority != self.objects.authority || plan.source_hash != self.manifest_sha256
            || receipt.attempt.is_nil() || receipt.data.is_empty() || receipt.data.len() >= receipt.output_files
            || receipt.output_files > MAX_STAGE_OUTPUTS || receipt.result.size() == 0
            || receipt.result.size() > self.metadata_budget || metadata.remaining() > self.metadata_budget
            || receipt.result.location() != &object_path(&result_path)? {
            return Err(invalid("Original ordinary stage receipt differs from its admitted source or grant"));
        }
        let total = receipt.data.iter().try_fold(receipt.result.size(), |bytes, (file, _)|
            bytes.checked_add(file.size())).ok_or_else(|| invalid("Ordinary stage receipt size overflow"))?;
        if total > receipt.output_bytes { return Err(invalid("Ordinary stage receipt exceeds its original grant")); }
        metadata.charge(receipt.result.size())?;
        let bytes = super::transaction_observe::read_exact_bytes(&receipt.result,
            self.metadata_budget, receipt.result_sha256).await?;
        let proto = pb::Transaction::decode(bytes.as_slice())
            .map_err(|error| invalid(format!("Invalid original SDK rewrite result: {error}")))?;
        let tx = Transaction::try_from(proto.clone())?;
        let Operation::Rewrite { groups, rewritten_indices, frag_reuse_index } = tx.operation else {
            return Err(invalid("Original stage result is not an SDK rewrite"));
        };
        if groups.len() != 1 || !rewritten_indices.is_empty() || frag_reuse_index.is_some() {
            return Err(invalid("Original SDK result is not one ordinary rewrite group"));
        }
        let group = groups.into_iter().next().expect("one exact group");
        let canonical = stage_transaction(self.manifest.version, receipt.attempt,
            plan.descriptor.stage_anchor(receipt.ordinal)?,
            &group.old_fragments, &group.new_fragments);
        if pb::Transaction::try_from(&canonical)? != proto || group.old_fragments != task.task.fragments
            || group.new_fragments.is_empty() || group.new_fragments.iter().any(|fragment|
                fragment.id != 0 || fragment.deletion_file.is_some())
        { return Err(invalid("Retained SDK result differs from its original planned ordinary group")); }
        let before = lineage(&group.old_fragments, self.manifest.version,
            self.manifest.next_row_id, self.metadata_budget)?;
        let after = lineage(&group.new_fragments, self.manifest.version,
            self.manifest.next_row_id, self.metadata_budget)?;
        if before != after || before.0 == 0 {
            return Err(invalid("Retained SDK result changed original stable row lineage"));
        }
        let expected = data_files(&group.new_fragments, task.options.max_bytes_per_file.unwrap_or(0) as u64)?;
        if expected.len() != receipt.data.len() { return Err(invalid("Incomplete original rewrite receipt closure")); }
        let mut by_path = receipt.data.into_iter().map(|(file, digest)|
            (file.location().clone(), (file, digest))).collect::<HashMap<_, _>>();
        if by_path.len() != expected.len() { return Err(invalid("Repeated original output receipt")); }
        let original = self.objects.receipts.values().map(|object| object.location().clone()).collect::<HashSet<_>>();
        let mut data = Vec::with_capacity(expected.len());
        for (relative, size) in expected {
            let path = object_path(&relative)?;
            if original.contains(&path) { return Err(invalid("Rewrite aliases accepted data")); }
            let (file, digest) = by_path.remove(&path).ok_or_else(|| invalid("Absent original output receipt"))?;
            if file.size() != size || exact_digest(&file).await? != digest {
                return Err(invalid("Original SDK data bytes differ from their exact physical receipt"));
            }
            data.push(ReopenedRewriteMember { relative, file, sha256: digest });
        }
        Ok(ReopenedOrdinaryRewriteStage {
            authority: self.objects.authority.clone(), source_hash: self.manifest_sha256,
            plan_sha256: plan.descriptor.plan_sha256,
            ordinal: receipt.ordinal, attempt: receipt.attempt, group, data,
        })
    }

    fn original_rewrite_groups(&self, plan: &OrdinaryCompactionPlan, stages: &[ReopenedOrdinaryRewriteStage])
            -> Result<(Vec<RewriteGroup>, HashSet<u64>)> {
        if plan.authority != self.objects.authority || plan.source_hash != self.manifest_sha256
            || stages.is_empty() || stages.len() != plan.task_count() {
            return Err(invalid("Rewrite candidate requires its complete original task cohort"));
        }
        let mut attempts = HashSet::new();
        let mut original_ids = HashSet::new();
        let mut new_paths = HashSet::new();
        let mut groups = Vec::with_capacity(stages.len());
        for (ordinal, (task, stage)) in plan.sdk.compaction_tasks().zip(stages).enumerate() {
            if stage.ordinal != ordinal || stage.authority != self.objects.authority
                || stage.source_hash != self.manifest_sha256 || stage.plan_sha256 != plan.descriptor.plan_sha256
                || !attempts.insert(stage.attempt)
                || stage.data.is_empty() || stage.group.old_fragments != task.task.fragments {
                return Err(invalid("Rewrite receipt differs from its original ordered attempt"));
            }
            for fragment in &stage.group.old_fragments {
                if !original_ids.insert(fragment.id) { return Err(invalid("Repeated rewrite input fragment")); }
            }
            for member in &stage.data {
                if !new_paths.insert(member.relative.as_str()) {
                    return Err(invalid("Repeated rewrite output data file"));
                }
            }
            groups.push(RewriteGroup {
                old_fragments: stage.group.old_fragments.clone(),
                new_fragments: stage.group.new_fragments.clone(),
            });
        }
        let original_files = self.objects.receipts.values().map(|object| object.location().clone())
            .collect::<HashSet<_>>();
        let base = self.objects.root(None)?;
        for relative in &new_paths {
            let path = Path::from_iter(base.parts().chain(Path::parse(*relative)?.parts()));
            if original_files.contains(&path) { return Err(invalid("Rewrite aliases original accepted data")); }
        }
        let new_count = stages.iter().try_fold(0u64, |count, stage|
            count.checked_add(stage.group.new_fragments.len() as u64))
            .ok_or_else(|| invalid("Rewrite fragment count overflow"))?;
        let old_highwater = self.manifest.max_fragment_id()
            .ok_or_else(|| invalid("Rewrite lacks original fragment highwater"))?;
        if old_highwater.checked_add(new_count).is_none_or(|id| id > u32::MAX as u64) {
            return Err(invalid("Rewrite fragment allocation exceeds the physical ID range"));
        }
        Ok((groups, original_ids))
    }

    fn require_rewrite_manifest(&self, stages: &[ReopenedOrdinaryRewriteStage], original_ids: &HashSet<u64>,
            manifest: &Manifest, indexed: bool) -> Result<()> {
        let old_highwater = self.manifest.max_fragment_id()
            .ok_or_else(|| invalid("Rewrite lacks original fragment highwater"))?;
        if manifest.next_row_id != self.manifest.next_row_id
            || manifest.schema != self.manifest.schema
            || manifest.schema.metadata != self.manifest.schema.metadata
            || Some(manifest.version) != self.manifest.version.checked_add(1) {
            return Err(invalid("Rewrite allocated logical row IDs or changed schema/version"));
        }
        if manifest.max_allocated_field_id != self.manifest.max_allocated_field_id
            || manifest.base_paths != self.manifest.base_paths || manifest.branch != self.manifest.branch
            || manifest.config != self.manifest.config || manifest.table_metadata != self.manifest.table_metadata
            || manifest.data_storage_format != self.manifest.data_storage_format
            || manifest.clustering != self.manifest.clustering
            || manifest.max_clustering_id != self.manifest.max_clustering_id || manifest.index_section.is_some() != indexed {
            return Err(invalid("Observed rewrite changed unrelated retained snapshot facts"));
        }
        use lance_table::feature_flags::{FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS};
        let visibility = FLAG_DELETION_FILES | FLAG_INLINE_DELETIONS;
        let mut bits = 0;
        for vector in manifest.fragments.iter().filter_map(|fragment| fragment.deletion_file.as_ref()) {
            bits |= FLAG_DELETION_FILES;
            if vector.is_inline() { bits |= FLAG_INLINE_DELETIONS; }
        }
        if (manifest.reader_feature_flags ^ self.manifest.reader_feature_flags) & !visibility != 0
            || (manifest.writer_feature_flags ^ self.manifest.writer_feature_flags) & !visibility != 0
            || manifest.reader_feature_flags & visibility != bits
            || manifest.writer_feature_flags & visibility != bits {
            return Err(invalid("Observed rewrite flags differ from actual retained visibility"));
        }
        let mut next_fragment = old_highwater + 1;
        let mut expected_fragments = HashSet::new();
        for original in self.manifest.fragments.iter().filter(|fragment| !original_ids.contains(&fragment.id)) {
            if !manifest.fragments.iter().any(|actual| actual == original) {
                return Err(invalid("Rewrite removed or changed an untouched fragment"));
            }
            expected_fragments.insert(original.id);
        }
        for stage in stages {
            let mut actual = Vec::with_capacity(stage.group.new_fragments.len());
            for new in &stage.group.new_fragments {
                let item = manifest.fragments.iter().find(|item| item.id == next_fragment)
                    .ok_or_else(|| invalid("Rewrite did not allocate from original fragment highwater"))?;
                if item.files != new.files || item.physical_rows != new.physical_rows
                    || item.deletion_file.is_some() || !item.overlays.is_empty()
                    || !expected_fragments.insert(item.id) {
                    return Err(invalid("SDK rewrite differs from its exact staged data files"));
                }
                actual.push(item.clone());
                next_fragment = next_fragment.checked_add(1).ok_or_else(|| invalid("Rewrite fragment highwater overflow"))?;
            }
            if lineage(&actual, self.manifest.version, self.manifest.next_row_id, self.metadata_budget)?
                != lineage(&stage.group.old_fragments, self.manifest.version, self.manifest.next_row_id,
                    self.metadata_budget)? {
                return Err(invalid("SDK candidate changed staged stable row identity"));
            }
        }
        if expected_fragments.len() != manifest.fragments.len()
            || manifest.max_fragment_id() != Some(next_fragment - 1) {
            return Err(invalid("SDK rewrite candidate contains unexpected fragments"));
        }
        Ok(())
    }

    /// Assemble only independently reopened complete groups with the official
    /// one-version manifest builder. No live Worker stage/spool is required and
    /// no result here is itself a publication or a drain witness.
    pub(crate) fn prepare_ordinary_compaction(
        &self, plan: &OrdinaryCompactionPlan, stages: &[ReopenedOrdinaryRewriteStage],
        intent: &str, transaction: uuid::Uuid, timestamp_nanos: u128,
    ) -> Result<PreparedSnapshotChange> {
        if plan.indexed_contributor.is_some() {
            return Err(invalid("Indexed rewrite must use its own exact finalization owner"));
        }
        let (groups, original_ids) = self.original_rewrite_groups(plan, stages)?;
        let prepared = build_ordinary_rewrite(
            &self.manifest, self.manifest_sha256, groups,
            intent, transaction, timestamp_nanos, self.metadata_budget,
        )?;
        self.require_rewrite_manifest(stages, &original_ids, &prepared.manifest, false)?;
        Ok(prepared)
    }

    /// Independent exact SDK observation after the final manifest and transaction
    /// have been written, joined, and retained under their original owner. It
    /// never builds another candidate or issues a write or publication.
    pub(crate) async fn observe_ordinary_compaction(&self, plan: &OrdinaryCompactionPlan,
            stages: &[ReopenedOrdinaryRewriteStage], intent: &str, transaction_id: uuid::Uuid,
            timestamp_nanos: u128, candidate_object: ExactObject, candidate_hash: [u8; 32],
            transaction_object: ExactObject, transaction_hash: [u8; 32]) -> Result<ObservedOrdinaryCompaction> {
        if plan.indexed_contributor.is_some() {
            return Err(invalid("Indexed rewrite must use its own exact finalization owner"));
        }
        self.observe_final_rewrite(plan, stages, intent, transaction_id, timestamp_nanos, candidate_object,
            candidate_hash, transaction_object, transaction_hash, None).await
    }

    /// Replay exact settled stages and then validate the official successor with independently reopened receipts.
    #[allow(dead_code)]
    pub(crate) async fn observe_indexed_compaction(&self, plan: &OrdinaryCompactionPlan,
            stages: &[ReopenedOrdinaryRewriteStage], intent: &str, transaction_id: uuid::Uuid,
            timestamp_nanos: u128, candidate_object: ExactObject, candidate_hash: [u8; 32],
            transaction_object: ExactObject, transaction_hash: [u8; 32],
            index_members: Vec<(String, ExactObject, [u8; 32])>) -> Result<ObservedOrdinaryCompaction> {
        if plan.indexed_contributor.is_none() || stages.len() != 1 || index_members.is_empty() {
            return Err(invalid("Indexed observation requires one settled BTree rewrite and its original slots"));
        }
        self.observe_final_rewrite(plan, stages, intent, transaction_id, timestamp_nanos, candidate_object,
            candidate_hash, transaction_object, transaction_hash, Some(index_members)).await
    }

    async fn observe_final_rewrite(&self, plan: &OrdinaryCompactionPlan,
            stages: &[ReopenedOrdinaryRewriteStage], intent: &str, transaction_id: uuid::Uuid,
            timestamp_nanos: u128, candidate_object: ExactObject, candidate_hash: [u8; 32],
            transaction_object: ExactObject, transaction_hash: [u8; 32],
            index_members: Option<Vec<(String, ExactObject, [u8; 32])>>) -> Result<ObservedOrdinaryCompaction> {
        let (mut groups, original_ids) = self.original_rewrite_groups(plan, stages)?;
        if intent.len() != 64 || !intent.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || transaction_id.is_nil() || timestamp_nanos <= self.manifest.timestamp_nanos {
            return Err(invalid("Observed ordinary rewrite requires its original immutable publication intent"));
        }
        let root = self.objects.root(None)?.clone();
        let manifest_path = format!("_pangrova/prepared/{intent}.manifest");
        let transaction_name = format!("{}-{}.txn", self.manifest.version, transaction_id.hyphenated());
        let transaction_path = format!("_transactions/{transaction_name}");
        let absolute = |relative: &str| -> Result<Path> {
            Ok(Path::from_iter(root.parts().chain(Path::parse(relative)?.parts())))
        };
        if candidate_object.location() != &absolute(&manifest_path)?
            || transaction_object.location() != &absolute(&transaction_path)? {
            return Err(invalid("Observed final rewrite metadata differs from its original exact paths"));
        }
        let (actual, transaction) = super::transaction_observe::reopen_exact_transaction_artifacts(
            &candidate_object, candidate_hash, &transaction_object, transaction_hash, self.metadata_budget,
        ).await?;
        let indexed = index_members.is_some();
        if indexed {
            // Indexed SDK writes seal actual allocated fragment IDs in their sidecar.
            let highwater = self.manifest.max_fragment_id()
                .ok_or_else(|| invalid("Indexed observation lacks original fragment highwater"))?;
            for (ordinal, fragment) in groups[0].new_fragments.iter_mut().enumerate() {
                if fragment.id != 0 {
                    return Err(invalid("Indexed observation cannot allocate an already assigned fragment"));
                }
                fragment.id = highwater + 1 + ordinal as u64;
            }
        }
        let rewritten_indices = match (&transaction.operation, plan.indexed_contributor, indexed) {
            (Operation::Rewrite { rewritten_indices, frag_reuse_index: None, .. }, Some(_), true) => {
                super::indexed_compaction::require_replacements(&plan.indexed_segments, rewritten_indices)?;
                rewritten_indices.clone()
            }
            (_, None, false) => Vec::new(),
            _ => return Err(invalid("Observed rewrite differs from the original indexed transaction")),
        };
        let successor = rewritten_indices.first().map(|index| index.new_id);
        let expected = TransactionBuilder::new(self.manifest.version, Operation::Rewrite {
            groups, rewritten_indices: rewritten_indices.clone(), frag_reuse_index: None,
        }).uuid(transaction_id.hyphenated().to_string()).tag(Some(intent.to_owned())).build();
        if pb::Transaction::try_from(&transaction)? != pb::Transaction::try_from(&expected)?
            || actual.timestamp_nanos != timestamp_nanos || actual.tag.as_deref() != Some(intent)
            || actual.transaction_file.as_deref() != Some(transaction_name.as_str()) {
            return Err(invalid("Observed final SDK transaction differs from original settled rewrite groups"));
        }
        self.require_rewrite_manifest(stages, &original_ids, &actual, indexed)?;
        let mut new_objects = stages.iter().flat_map(|stage| stage.data.iter()
            .map(|member| (member.relative.clone(), member.file.clone())))
            .collect::<BTreeMap<_, _>>();
        let mut receipts = HashMap::new();
        let mut retained = Vec::new();
        let mut generated = Vec::new();
        let old_highwater = self.manifest.max_fragment_id().ok_or_else(|| invalid("Original fragment highwater"))?;
        for fragment in actual.fragments.iter() {
            for file in &fragment.files {
                let relative = format!("data/{}", Path::parse(&file.path)?.as_ref());
                let object = if fragment.id <= old_highwater {
                    // The original unchanged fragment was already compared exactly above.
                    self.objects.file(&self.manifest, file)?
                } else {
                    new_objects.remove(&relative).ok_or_else(|| invalid("Observed rewrite output lacks original receipt"))?
                };
                let member = ObservedOrdinaryMember { relative_path: relative.clone(), bytes: object.size() };
                if fragment.id <= old_highwater { retained.push(member); }
                else { generated.push(member); }
                if object.location() != &absolute(&relative)? || receipts.insert((None, object.location().clone()), object).is_some() {
                    return Err(invalid("Observed rewrite data closure differs from its exact original receipts"));
                }
            }
        }
        if !new_objects.is_empty() || generated.is_empty() {
            return Err(invalid("Observed final rewrite omitted original physical outputs"));
        }
        let mut original_index_members = Vec::new();
        if let Some(index_members) = index_members {
            let successor = successor.ok_or_else(|| invalid("Indexed observation lacks its successor"))?;
            let prefix = format!("_indices/{successor}/");
            for (relative, object, sha256) in index_members {
                if !relative.starts_with(&prefix) || object.location() != &absolute(&relative)?
                    || receipts.contains_key(&(None, object.location().clone())) {
                    return Err(invalid("Indexed observation does not own its exact successor receipt"));
                }
                let bytes = object.size();
                receipts.insert((None, object.location().clone()), object);
                original_index_members.push((relative, bytes, sha256));
            }
        }
        let version = actual.version;
        let schema_sha256 = legacy_digest(&Schema::from(&actual.schema))?;
        let candidate = SnapshotReadSession::open(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: intent.to_owned(), schema_sha256,
            },
            version, manifest_sha256: candidate_hash, manifest: candidate_object, dataset_root: root,
            bases: HashMap::new(), objects: receipts,
        }, self.row_budget, self.metadata_budget, self.decoded_budget).await?;
        if successor.is_some() {
            super::indexed_compaction::observe_exact_indexed_successor(
                self, &candidate, &plan.indexed_segments, &rewritten_indices, &original_index_members,
            ).await?;
        }
        let rows = candidate.stable_scope().await?.visible_rows();
        if rows != self.stable_scope().await?.visible_rows() {
            return Err(invalid("Observed final rewrite changed the original visible row count"));
        }
        retained.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        generated.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
        Ok(ObservedOrdinaryCompaction { version, rows, source_manifest_sha256: self.manifest_sha256,
            schema_sha256, manifest_sha256: candidate_hash, transaction_sha256: transaction_hash, retained, generated })
    }
}

#[cfg(test)]
mod indexed_compaction_fixture {
    use super::*;
    use arrow_array::RecordBatchIterator;
    use lance::{dataset::WriteParams, index::DatasetIndexExt};
    use lance_index::{IndexType, scalar::{BuiltinIndexType, ScalarIndexParams}};
    use lance_table::io::commit::write_manifest_file_to_path;
    use object_store::{local::LocalFileSystem, ObjectStoreExt};
    use uuid::Uuid;

    struct FixtureDirectory(std::path::PathBuf);
    impl Drop for FixtureDirectory {
        fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
    }

    async fn at(store: &Arc<dyn ObjectStore>, path: &Path) -> ExactObject {
        ExactObject::new(store.clone(), crate::table::control_metadata::observe(store.as_ref(), path, None)
            .await.unwrap(), TRANSFER_CHUNK).unwrap()
    }

    async fn place(store: &Arc<dyn ObjectStore>, root: &Path, relative: &str,
        mut chunks: BoxStream<'static, object_store::Result<bytes::Bytes>>,
    ) -> ExactObject {
        let path = Path::from_iter(root.parts().chain(Path::parse(relative).unwrap().parts()));
        let mut bytes = Vec::new();
        while let Some(chunk) = chunks.try_next().await.unwrap() { bytes.extend(&chunk); }
        store.put(&path, bytes.into()).await.unwrap();
        at(store, &path).await
    }

    #[test]
    fn indexed_btree_rewrite_reopens_frozen_objects_without_original_writer_state() {
        exercise_btree_rewrite(false);
    }

    #[test]
    fn three_complete_btree_segments_consolidate_into_one_reopened_successor() {
        exercise_btree_rewrite(true);
    }

    fn exercise_btree_rewrite(three: bool) {
        tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(async {
            let fixture = FixtureDirectory(std::env::temp_dir().join(format!("pangrova-indexed-compact-{}", Uuid::new_v4())));
            std::fs::create_dir_all(&fixture.0).unwrap();
            let dataset_path = fixture.0.join("table.lance");
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let values = if three { vec![7, 1, 7, 9, 7, -2] } else { vec![7, 1, 7, 9] };
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))]).unwrap();
            let reader = RecordBatchIterator::new([Ok(batch)], schema);
            let mut dataset = Dataset::write(reader, dataset_path.to_str().unwrap(), Some(WriteParams {
                max_rows_per_file: 2, max_rows_per_group: 2, enable_stable_row_ids: true,
                data_storage_version: Some(LanceFileVersion::V2_0), ..Default::default()
            })).await.unwrap();
            let fragment_ids = dataset.get_fragments().iter().map(|fragment| fragment.id() as u32).collect::<Vec<_>>();
            assert_eq!(fragment_ids.len(), if three { 3 } else { 2 });
            let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
            let mut segments = Vec::new();
            for group in fragment_ids.chunks(if three { 1 } else { fragment_ids.len() }) {
                let segment = dataset.create_index_builder(&["id"], IndexType::BTree, &params)
                    .name("id_exact".into()).fragments(group.to_vec()).execute_uncommitted().await.unwrap();
                segments.push(segment);
            }
            dataset.commit_existing_index_segments("id_exact", "id", segments).await.unwrap();
            let indexed = dataset.load_indices_by_name("id_exact").await.unwrap();
            assert_eq!(indexed.len(), if three { 3 } else { 1 });
            let mut predecessors = indexed.iter().map(|item| item.uuid).collect::<Vec<_>>();
            predecessors.sort_unstable();
            let index = indexed.iter().find(|item| item.uuid == predecessors[0]).unwrap();

            let root = Path::from_absolute_path(&dataset_path).unwrap();
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let h = crate::storage::sdk::scoped_lance_store(store.clone());
            let mut manifest = dataset.manifest().clone();
            manifest.activate_non_reusable_field_ids();
            manifest.writer_feature_flags |= lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;
            let original_tag = "a".repeat(64);
            manifest.tag = Some(original_tag.clone());
            let manifest_path = root.clone().join("_pangrova").join("prepared").join(format!("{original_tag}.manifest"));
            write_manifest_file_to_path(&h, &mut manifest, Some(indexed.clone()), &manifest_path, None).await.unwrap();
            let manifest_object = at(&store, &manifest_path).await;
            let source_sha256 = exact_digest(&manifest_object).await.unwrap();
            let schema_sha256 = legacy_digest(&Schema::from(&manifest.schema)).unwrap();
            let mut objects = HashMap::new();
            for file in manifest.fragments.iter().flat_map(|fragment| &fragment.files) {
                let path = root.clone().join("data").join(file.path.as_str());
                objects.insert((None, path.clone()), at(&store, &path).await);
            }
            for segment in &indexed {
                for file in segment.files.as_ref().unwrap() {
                    let path = root.clone().join("_indices").join(segment.uuid.to_string()).join(file.path.as_str());
                    objects.insert((None, path.clone()), at(&store, &path).await);
                }
            }
            const BUDGET: u64 = 8 * 1024 * 1024;
            let original = SnapshotReadSession::open(SnapshotReadInput {
                membership: ReadMembership::CatalogV1 { id: original_tag, schema_sha256 },
                version: manifest.version, manifest_sha256: source_sha256, manifest: manifest_object,
                dataset_root: root.clone(), bases: HashMap::new(), objects,
            }, 32, BUDGET, BUDGET as usize).await.unwrap();
            let options = CompactionOptions {
                scope: CompactionScope::RewriteFragments, compaction_mode: Some(CompactionMode::Reencode),
                target_rows_per_fragment: 8, max_rows_per_group: 2, max_bytes_per_file: Some(1024 * 1024),
                materialize_deletions: true, num_threads: Some(1), batch_size: Some(2),
                io_buffer_size: Some(1024 * 1024), data_cache_bytes: Some(1024 * 1024),
                max_source_fragments: Some(8), max_source_rows: Some(32), max_source_bytes: Some(BUDGET),
                data_storage_version: Some(LanceFileVersion::V2_0), ..Default::default()
            };
            assert!(original.plan_ordinary_compaction(&options).await.is_err());
            let field = index.fields[0];
            let plan = original.plan_recorded_btree_compaction(&options, index.uuid, field).await.unwrap();
            assert!(original.plan_recorded_btree_compaction(&options, index.uuid, -1).await.is_err());
            assert!(original.plan_recorded_btree_compaction(&options, index.uuid, field + 1).await.is_err());
            assert!(original.plan_recorded_btree_compaction(&options, Uuid::new_v4(), field).await.is_err());
            if three {
                assert!(original.plan_recorded_btree_compaction(&options, predecessors[1], field).await.is_err());
                let limited = CompactionOptions { max_source_fragments: Some(2), ..options.clone() };
                assert!(original.plan_recorded_btree_compaction(&limited, index.uuid, field).await.is_err());
            }
            let plan = original.reopen_indexed_btree_compaction_plan(&options, plan.descriptor()).await.unwrap();
            let attempt = Uuid::new_v4();
            let mut stage = original.stage_ordinary_compaction(&plan, 0, attempt, &fixture.0, 8, BUDGET).await.unwrap();
            let result_bytes = stage.freeze_result(BUDGET).unwrap();
            let result_sha256 = Sha256::digest(&result_bytes).into();
            let result_path = Path::from_iter(root.parts().chain(
                Path::parse(ordinary_rewrite_result_relative(attempt)).unwrap().parts()));
            store.put(&result_path, result_bytes.into()).await.unwrap();
            let mut data = Vec::new();
            let mut objects = HashMap::new();
            for output in stage.outputs() {
                let file = place(&store, &root, output.relative(), output.chunks().await.unwrap()).await;
                data.push((file.clone(), output.sha256()));
                objects.insert((None, file.location().clone()), file);
            }
            stage.retire().unwrap();
            let reopened = original.reopen_ordinary_compaction_stage(&plan, OrdinaryRewriteReceipt {
                ordinal: 0, attempt, result: at(&store, &result_path).await, result_sha256,
                data, output_files: 8, output_bytes: BUDGET,
            }, &MetadataReadBudget::new(BUDGET)).await.unwrap();
            let tag = "b".repeat(64);
            assert!(original.freeze_recorded_btree_rewrite(&plan, &reopened, std::path::Path::new("relative"),
                BUDGET, 8, BUDGET, &tag, Uuid::new_v4(), manifest.timestamp_nanos + 1_000_000).await.is_err());
            let transaction_id = Uuid::new_v4();
            let final_timestamp = manifest.timestamp_nanos + 1_000_000;
            let (frozen, mut remapped) = original.freeze_recorded_btree_rewrite(&plan, &reopened, &fixture.0,
                BUDGET, 8, BUDGET, &tag, transaction_id, final_timestamp).await.unwrap();
            let seal = remapped.seal_for_observation(&frozen).unwrap();
            use crate::write::snapshot_change::{initial_ordinary_tests::accepted_ref, read_ordinary_write_base};
            let reference = accepted_ref("s3://bucket/ordinary", frozen.version, &tag, schema_sha256, &frozen);
            assert!(read_ordinary_write_base(&frozen.manifest_bytes, &reference, false).await.is_err());
            let (retired, retirement) = read_ordinary_write_base(&frozen.manifest_bytes, &reference, true).await.unwrap();
            assert!(retirement.is_some() && retired.index_section.is_none());
            let mut foreign = reference.clone();
            foreign.membership_id = original.membership.id().to_owned();
            assert!(read_ordinary_write_base(&frozen.manifest_bytes, &foreign, true).await.is_err());
            let sidecar = Transaction::try_from(pb::Transaction::decode(frozen.transaction_bytes.as_slice())
                .unwrap()).unwrap();
            let Operation::Rewrite { rewritten_indices, groups, frag_reuse_index: None } = sidecar.operation else {
                panic!("Expected an official SDK Rewrite transaction")
            };
            assert_eq!(groups.len(), 1);
            assert_eq!(groups[0].old_fragments, *manifest.fragments);
            assert_eq!(groups[0].new_fragments.len(), 1);
            assert_eq!(rewritten_indices.iter().map(|entry| entry.old_id).collect::<Vec<_>>(), predecessors);
            let successor = rewritten_indices[0].new_id;
            assert!(!predecessors.contains(&successor));
            assert!(rewritten_indices.iter().all(|entry| entry.new_id == successor));
            if three {
                use super::super::indexed_compaction::require_replacements;
                assert!(require_replacements(&predecessors, &rewritten_indices[..2]).is_err());
                let mut split = rewritten_indices.clone();
                split[2].new_id = Uuid::new_v4();
                assert!(require_replacements(&predecessors, &split).is_err());
                let mut repeated = rewritten_indices.clone();
                repeated[1].old_id = repeated[0].old_id;
                assert!(require_replacements(&predecessors, &repeated).is_err());
                let mut altered = rewritten_indices.clone();
                altered[1].new_index_files = None;
                assert!(require_replacements(&predecessors, &altered).is_err());
            }
            let mut index_receipts = Vec::new();
            for output in &remapped.outputs {
                let file = place(&store, &root, &output.relative, output.chunks().await.unwrap()).await;
                index_receipts.push((output.relative.clone(), file.clone(), output.sha256));
                objects.insert((None, file.location().clone()), file);
            }
            remapped.retire().unwrap();
            let transaction_path = root.clone().join("_transactions").join(frozen.transaction_file.as_str());
            let candidate_path = root.clone().join("_pangrova").join("prepared").join(format!("{tag}.manifest"));
            store.put(&transaction_path, frozen.transaction_bytes.into()).await.unwrap();
            store.put(&candidate_path, frozen.manifest_bytes.into()).await.unwrap();
            let candidate = SnapshotReadSession::open(SnapshotReadInput {
                membership: ReadMembership::CatalogV1 { id: tag.clone(), schema_sha256 }, version: frozen.version,
                manifest_sha256: frozen.candidate_manifest_sha256, manifest: at(&store, &candidate_path).await,
                dataset_root: root, bases: HashMap::new(), objects,
            }, 32, BUDGET, BUDGET as usize).await.unwrap();
            assert_eq!(candidate.manifest.fragments.len(), 1);
            let idle = candidate.plan_recorded_btree_compaction(&options, successor, field).await.unwrap();
            assert_eq!(idle.task_count(), 0);
            assert_eq!(idle.descriptor().indexed_contributor, Some(successor));
            assert!(candidate.plan_recorded_btree_compaction(&options, index.uuid, field).await.is_err());
            let transaction = at(&store, &transaction_path).await;
            super::super::indexed_compaction::observe_private_btree_rewrite(
                &original, &candidate, &transaction, &seal, plan.descriptor().plan_sha256, attempt, BUDGET,
            ).await.unwrap();
            assert!(super::super::indexed_compaction::observe_private_btree_rewrite(
                &original, &candidate, &transaction, &seal, plan.descriptor().plan_sha256, Uuid::new_v4(), BUDGET,
            ).await.is_err());
            // Exercise the actual observer path without the producer's in-memory seal or remap owner.
            let observed = original.observe_indexed_compaction(
                &plan, std::slice::from_ref(&reopened), &tag, transaction_id, final_timestamp,
                at(&store, &candidate_path).await, frozen.candidate_manifest_sha256,
                transaction.clone(), frozen.transaction_sha256, index_receipts.clone(),
            ).await.unwrap();
            assert_eq!(observed.version, frozen.version);
            assert_eq!(observed.rows, if three { 6 } else { 4 });
            index_receipts[0].2 = [0; 32];
            assert!(original.observe_indexed_compaction(
                &plan, std::slice::from_ref(&reopened), &tag, transaction_id, final_timestamp,
                at(&store, &candidate_path).await, frozen.candidate_manifest_sha256,
                transaction, frozen.transaction_sha256, index_receipts,
            ).await.is_err());
            // Each read remains bound to its own accepted version, even with identical logical row IDs.
            assert!(candidate.indexed_i64_addresses(source_sha256, field, 7).await.is_err());
            assert!(original.indexed_i64_addresses(frozen.candidate_manifest_sha256, field, 7).await.is_err());
            // The serving lookup must use the successor contributor, not an ordinary scan or the old segment.
            // Compare stable IDs: compaction moves physical rows without changing the logical population.
            for (key, matches) in [(7, if three { 3 } else { 2 }), (1, 1), (99, 0), (-2, usize::from(three))] {
                let before = if three {
                    original.original_three_segment_matches(source_sha256, field, key).await.unwrap()
                } else {
                    original.indexed_i64_addresses(source_sha256, field, key).await.unwrap()
                };
                let after = candidate.indexed_i64_addresses(frozen.candidate_manifest_sha256, field, key).await.unwrap();
                assert_eq!(before.segment_uuid, index.uuid);
                assert_eq!(after.segment_uuid, successor);
                assert_ne!(after.segment_uuid, before.segment_uuid);
                let original_page = before.page(source_sha256, 0, 4).unwrap();
                let successor_page = after.page(frozen.candidate_manifest_sha256, 0, 4).unwrap();
                assert_eq!(original_page.total_matches, matches);
                assert_eq!(successor_page.total_matches, matches);
                assert_eq!(successor_page.next_offset, None);
                let stable = |page: super::super::index_query::IndexedRowAddressPage<'_>| {
                    page.stable_row_ids.unwrap().iter().copied().collect::<std::collections::BTreeSet<_>>()
                };
                assert_eq!(stable(original_page), stable(successor_page));
            }
        });
    }
}
