//! Indexed Lance compaction: preserve the original task and asset authority,
//! while staging exactly one BTree remap and independently observing its data.
use super::*;
use std::path::Path as FsPath;

use lance::index::DatasetIndexExt;
use lance_table::{
    format::{ManifestBuildConfig, is_detached_version, pb},
    transaction::{Operation, RewrittenIndex, TransactionBuilder, validate_operation},
};
use prost::Message;
use uuid::Uuid;

use crate::{
    write::snapshot_change::FrozenSnapshotCandidate,
    write::private_generated_stage::GeneratedStageStore,
};
use super::scalar_index_build::{
    IO_CHUNK, MAX_INDEX_BYTES, OfficialIndexOutput, closed_index_output,
    freeze_prepared_indexed_snapshot, seal_exact_sdk_btree_members,
};

/// Only a closed SDK spill owner and digest-sealed files. The original
/// compaction task still owns any future transfer and catalog settlement.
#[allow(dead_code)]
pub(crate) struct PrivateBTreeRemapStage {
    pub(super) source_sha256: [u8; 32],
    pub(super) plan_sha256: [u8; 32],
    pub(super) attempt: Uuid,
    data_members: Vec<super::ordinary_compaction::ClosedRewriteDataMember>,
    pub(crate) field_id: i32,
    pub(super) group: lance_table::transaction::RewriteGroup,
    pub(super) expected_coverage: Vec<(Uuid, roaring::RoaringBitmap)>,
    pub(crate) index: RewrittenIndex,
    predecessors: Vec<Uuid>,
    pub(crate) outputs: Vec<OfficialIndexOutput>,
    stage: Arc<GeneratedStageStore>,
}

#[allow(dead_code)]
impl PrivateBTreeRemapStage {
    pub(crate) fn retire(&mut self) -> Result<()> {
        if Arc::strong_count(&self.stage) != self.outputs.len() + 1 {
            return Err(invalid("BTree remap stage transfers have not joined"));
        }
        self.stage.retire().map_err(invalid)?;
        self.outputs.clear();
        Ok(())
    }
}

#[derive(Clone)]
#[allow(dead_code)]
pub(super) struct ClosedBTreeRemapMember {
    relative: String,
    bytes: u64,
    sha256: [u8; 32],
}

#[allow(dead_code)]
pub(super) struct PrivateBTreeRewriteSeal {
    source_sha256: [u8; 32],
    plan_sha256: [u8; 32],
    attempt: Uuid,
    predecessors: Vec<Uuid>,
    successor: Uuid,
    expected_coverage: Vec<(Uuid, roaring::RoaringBitmap)>,
    manifest_sha256: [u8; 32],
    transaction_sha256: [u8; 32],
    index_members: Vec<ClosedBTreeRemapMember>,
    data_members: Vec<super::ordinary_compaction::ClosedRewriteDataMember>,
}

#[allow(dead_code)]
impl PrivateBTreeRemapStage {
    fn replacements(&self) -> Vec<RewrittenIndex> {
        self.predecessors.iter().map(|id| RewrittenIndex { old_id: *id, ..self.index.clone() }).collect()
    }

    pub(super) fn seal_for_observation(&self, frozen: &FrozenSnapshotCandidate) -> Result<PrivateBTreeRewriteSeal> {
        if frozen.source_manifest_sha256 != self.source_sha256 || self.outputs.is_empty() {
            return Err(invalid("BTree rewrite metadata does not belong to its original staged owner"));
        }
        let transaction = lance_table::transaction::Transaction::try_from(
            pb::Transaction::decode(frozen.transaction_bytes.as_slice())
                .map_err(|error| invalid(error.to_string()))?)?;
        if !matches!(&transaction.operation, Operation::Rewrite { groups, rewritten_indices, frag_reuse_index }
            if groups.len() == 1 && groups[0].old_fragments == self.group.old_fragments
                && groups[0].new_fragments == self.group.new_fragments
                && rewritten_indices == &self.replacements()
                && frag_reuse_index.is_none())
        {
            return Err(invalid("BTree rewrite frozen transaction differs from its original exact stage"));
        }
        Ok(PrivateBTreeRewriteSeal {
            source_sha256: self.source_sha256, plan_sha256: self.plan_sha256, attempt: self.attempt,
            predecessors: self.predecessors.clone(), successor: self.index.new_id,
            expected_coverage: self.expected_coverage.clone(), manifest_sha256: frozen.candidate_manifest_sha256,
            transaction_sha256: frozen.transaction_sha256, index_members: self.closed_members(),
            data_members: self.data_members.clone(),
        })
    }

    fn closed_members(&self) -> Vec<ClosedBTreeRemapMember> {
        self.outputs.iter().map(|file| ClosedBTreeRemapMember {
            relative: file.relative.clone(), bytes: file.size(), sha256: file.sha256,
        }).collect()
    }
}

#[allow(dead_code)]
pub(super) async fn observe_private_btree_rewrite(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, transaction: &ExactObject,
    seal: &PrivateBTreeRewriteSeal, original_plan: [u8; 32], original_attempt: Uuid, physical_budget: u64,
) -> Result<()> {
    if original.manifest_sha256 != seal.source_sha256 || candidate.manifest_sha256 != seal.manifest_sha256
        || original_plan != seal.plan_sha256 || original_attempt != seal.attempt || original_attempt.is_nil()
        || seal.data_members.is_empty() || seal.index_members.is_empty() || physical_budget == 0
        || original.objects.root(None)? != candidate.objects.root(None)?
    {
        return Err(invalid("Indexed rewrite observation differs from the original settled task"));
    }
    let root = candidate.objects.root(None)?;
    let (manifest, transaction) = {
        let name = candidate.manifest.transaction_file.as_deref()
            .ok_or_else(|| invalid("Indexed rewrite lacks original final sidecar"))?;
        let relative = Path::parse(name)?;
        if relative.parts().count() != 1 || relative.as_ref() != name
            || transaction.location() != &root.clone().join("_transactions").join(name)
        {
            return Err(invalid("Indexed rewrite observer received a foreign final sidecar"));
        }
        super::transaction_observe::reopen_exact_transaction_artifacts(
            &candidate.manifest_object, seal.manifest_sha256, transaction, seal.transaction_sha256,
            original.metadata_budget,
        ).await?
    };
    let Operation::Rewrite { groups, rewritten_indices, frag_reuse_index: None } = transaction.operation else {
        return Err(invalid("Indexed rewrite sidecar differs from its original transaction kind"));
    };
    if groups.len() != 1
        || require_replacements(&seal.predecessors, &rewritten_indices)? != seal.successor
        || transaction.read_version != original.manifest.version
        || Some(manifest.version) != original.manifest.version.checked_add(1)
        || manifest.version != candidate.manifest.version || manifest.tag != candidate.manifest.tag
    {
        return Err(invalid("Indexed rewrite sidecar differs from its retained successor"));
    }
    let original_inventory = original.index_inventory_page(
        seal.source_sha256, 0, index_query::MAX_QUERY_FRAGMENTS,
    ).await?;
    let original_field = original_inventory.segments.iter()
        .find(|index| Some(&index.uuid) == seal.predecessors.first())
        .filter(|index| original_inventory.next_offset.is_none()
            && index.results_are_row_addrs() && index.supports_eager_remap() && index.base_id.is_none())
        .and_then(|index| match index.fields.as_slice() { [field] => Some(*field), _ => None })
        .ok_or_else(|| invalid("Indexed rewrite observer did not reopen the original BTree field"))?;
    let source_fragments = original.manifest.fragments.iter()
        .map(|fragment| (fragment.id, fragment)).collect::<BTreeMap<_, _>>();
    let mut old_fragments = HashSet::new();
    if groups[0].old_fragments.is_empty() || groups[0].old_fragments.iter().any(|old|
        !old_fragments.insert(old.id) || source_fragments.get(&old.id).copied() != Some(old)
    ) {
        return Err(invalid("Indexed rewrite replaced a fragment outside the retained source"));
    }
    let expected = seal.data_members.iter().map(|member| (member.relative.as_str(), member))
        .collect::<BTreeMap<_, _>>();
    if expected.len() != seal.data_members.len() {
        return Err(invalid("Indexed rewrite observer repeats an original DATA receipt"));
    }
    let index_bytes = seal.index_members.iter().try_fold(0u64, |total, member| total.checked_add(member.bytes))
        .ok_or_else(|| invalid("Indexed rewrite observation INDEX extent overflow"))?;
    let total = seal.data_members.iter().try_fold(index_bytes, |bytes, member| bytes.checked_add(member.bytes))
        .filter(|bytes| *bytes <= physical_budget)
        .ok_or_else(|| invalid("Indexed rewrite observation exceeds original physical budget"))?;
    let mut read = HashSet::new();
    for fragment in &groups[0].new_fragments {
        if !candidate.manifest.fragments.iter().any(|actual| actual == fragment) {
            return Err(invalid("Indexed rewrite observation lacks its exact new data fragment"));
        }
        for file in &fragment.files {
            let name = format!("data/{}", file.path);
            let advertised = expected.get(name.as_str())
                .ok_or_else(|| invalid("Indexed rewrite has no original DATA receipt for the new fragment"))?;
            let object = candidate.objects.file(&candidate.manifest, file)?;
            if advertised.bytes == 0 || advertised.bytes != object.size() || !read.insert(name)
                || super::ordinary_compaction::exact_digest(&object).await? != advertised.sha256
            {
                return Err(invalid("Indexed rewrite provider DATA differs from its original retained bytes"));
            }
        }
    }
    if read.len() != expected.len() || total == index_bytes {
        return Err(invalid("Indexed rewrite did not observe all elected original DATA outputs"));
    }
    observe_btree_remap_members(candidate, seal.manifest_sha256, seal.successor, &seal.index_members,
        index_bytes).await?;
    let mut expected = BTreeMap::new();
    let mut covered = roaring::RoaringBitmap::new();
    for (id, bitmap) in &seal.expected_coverage {
        let successor = if seal.predecessors.contains(id) { seal.successor } else { *id };
        if !covered.is_disjoint(bitmap) || expected.insert(successor, bitmap).is_some() {
            return Err(invalid("Indexed rewrite observation has conflicting successor coverage"));
        }
        covered |= bitmap;
    }
    let page = candidate.index_inventory_page(seal.manifest_sha256, 0, index_query::MAX_QUERY_FRAGMENTS).await?;
    if page.next_offset.is_some() || page.segments.len() != expected.len()
        || page.segments.iter().any(|index| index.fragment_bitmap.as_ref() != expected.get(&index.uuid).copied())
    {
        return Err(invalid("Indexed rewrite observation changed its exact successor coverage"));
    }
    let field = page.segments.iter().find(|index| index.uuid == seal.successor)
        .and_then(|index| match index.fields.as_slice() { [field] => Some(*field), _ => None })
        .ok_or_else(|| invalid("Indexed rewrite observer requires the original BTree field"))?;
    if field != original_field {
        return Err(invalid("Indexed rewrite successor changed the original stable BTree field"));
    }
    let mut residual = Vec::new();
    for fragment in candidate.manifest.fragments.iter() {
        let id = u32::try_from(fragment.id).map_err(|_| invalid("Indexed rewrite observer fragment ID overflow"))?;
        if !covered.contains(id) {
            let rows = fragment.physical_rows.filter(|rows| *rows > 0)
                .ok_or_else(|| invalid("Indexed rewrite observer lacks the original residual row count"))?;
            residual.push((id, rows as u64));
        }
    }
    residual.sort_unstable();
    let segments = expected.keys().copied().collect::<Vec<_>>();
    candidate.observe_scalar_i64_admitted_coverage(seal.manifest_sha256, field, &segments, &residual).await?;
    Ok(())
}

/// Every replaced segment must appear exactly once, in canonical order, and
/// all replacements must reference the very same generated SDK object inventory.
pub(crate) fn require_replacements(predecessors: &[Uuid], replacements: &[RewrittenIndex]) -> Result<Uuid> {
    let first = replacements.first().ok_or_else(|| invalid("Missing BTree replacement"))?;
    if !matches!(predecessors.len(), 1 | 3) || predecessors.len() != replacements.len()
        || predecessors.windows(2).any(|pair| pair[0] >= pair[1])
        || first.new_id.is_nil() || predecessors.contains(&first.new_id)
        || first.new_index_files.as_ref().is_none_or(Vec::is_empty)
        || first.new_index_details.to_msg::<lance_index::pbold::BTreeIndexDetails>().is_err()
        || predecessors.iter().zip(replacements).any(|(old, entry)|
            old.is_nil() || *old != entry.old_id || entry.new_id != first.new_id
            || entry.new_index_version != first.new_index_version
            || entry.new_index_details != first.new_index_details || entry.new_index_files != first.new_index_files)
    {
        return Err(invalid("BTree replacement differs from its complete original or successor roster"));
    }
    Ok(first.new_id)
}

/// Independently reconstruct the SDK's one-to-one remap or atomic many-to-one replacement.
/// Coverage is always derived from the actual physical row domain of the successor.
fn expected_successor(original: &[IndexMetadata], predecessors: &[Uuid], replacements: &[RewrittenIndex],
    coverage: roaring::RoaringBitmap,
) -> Result<IndexMetadata> {
    let successor = require_replacements(predecessors, replacements)?;
    let mut ids = original.iter().map(|index| index.uuid).collect::<Vec<_>>();
    ids.sort_unstable();
    if ids != predecessors || coverage.is_empty() {
        return Err(invalid("BTree rewrite changed the original raw index roster"));
    }
    let mut expected = original[0].clone();
    let replacement = &replacements[0];
    expected.uuid = successor;
    expected.fragment_bitmap = Some(coverage);
    expected.files = replacement.new_index_files.clone();
    if predecessors.len() > 1 {
        expected.index_details = Some(Arc::new(replacement.new_index_details.clone()));
        expected.index_version = i32::try_from(replacement.new_index_version)
            .map_err(|_| invalid("BTree successor version exceeds the SDK metadata domain"))?;
        expected.dataset_version = original.iter().map(|index| index.dataset_version).min()
            .ok_or_else(|| invalid("BTree replacement lacks original segments"))?;
        expected.clustering_id = None;
        expected.metadata.clear();
    }
    Ok(expected)
}

pub(super) async fn observe_exact_indexed_successor(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, predecessors: &[Uuid],
    replacements: &[RewrittenIndex], members: &[(String, u64, [u8; 32])],
) -> Result<()> {
    let successor = require_replacements(predecessors, replacements)?;
    let original_inventory = original.index_inventory_page(
        original.manifest_sha256, 0, index_query::MAX_QUERY_FRAGMENTS,
    ).await?;
    let candidate_inventory = candidate.index_inventory_page(
        candidate.manifest_sha256, 0, index_query::MAX_QUERY_FRAGMENTS,
    ).await?;
    let coverage = candidate.manifest.fragments.iter().map(|fragment| u32::try_from(fragment.id)
        .map_err(|_| invalid("BTree successor fragment ID overflow"))).collect::<Result<roaring::RoaringBitmap>>()?;
    let expected_index = expected_successor(original_inventory.segments, predecessors, replacements, coverage)?;
    let [field] = expected_index.fields.as_slice() else {
        return Err(invalid("Indexed observation requires its original stable field"));
    };
    if original_inventory.next_offset.is_some() || candidate_inventory.next_offset.is_some()
        || candidate_inventory.segments != std::slice::from_ref(&expected_index)
        || original_inventory.segments.iter().any(|entry| entry.fields != expected_index.fields
            || entry.name != expected_index.name || !entry.results_are_row_addrs()
            || !entry.supports_eager_remap() || entry.base_id.is_some())
    {
        return Err(invalid("Indexed observation differs from its complete retained BTree or successor"));
    }
    let before = original.observe_scalar_i64_population(
        original.manifest_sha256, *field, predecessors, &[],
    ).await?;
    let expected = members.iter().map(|(relative, bytes, sha256)| ClosedBTreeRemapMember {
        relative: relative.clone(), bytes: *bytes, sha256: *sha256,
    }).collect::<Vec<_>>();
    let budget = expected.iter().try_fold(0u64, |total, member| total.checked_add(member.bytes))
        .ok_or_else(|| invalid("Indexed successor observation byte count overflow"))?;
    observe_btree_remap_members(candidate, candidate.manifest_sha256, successor, &expected, budget).await?;
    let after = candidate.observe_scalar_i64_population(
        candidate.manifest_sha256, *field, &[successor], &[],
    ).await?;
    if predecessors.len() == 3 && before != after {
        return Err(invalid("Consolidated BTree changed a stable row identity or its original key"));
    }
    Ok(())
}

/// Observe only the remapped index members through a new accepted read
/// session. No writer store or stage lease is inherited from the producer.
#[allow(dead_code)]
pub(super) async fn observe_btree_remap_members(
    candidate: &SnapshotReadSession, expected_manifest: [u8; 32], expected_segment: Uuid,
    expected: &[ClosedBTreeRemapMember], index_read_budget: u64,
) -> Result<()> {
    if candidate.manifest_sha256 != expected_manifest || expected_segment.is_nil()
        || expected.is_empty() || expected.len() > index_query::MAX_QUERY_FRAGMENTS
        || index_read_budget == 0 || index_read_budget > MAX_INDEX_BYTES
    {
        return Err(invalid("BTree remap observer differs from its exact original grant"));
    }
    let refreshed = candidate.manifest_object.verify().await?;
    if refreshed.size != candidate.manifest_object.size() {
        return Err(invalid("BTree remap observer changed its exact manifest extent"));
    }
    let page = candidate.index_inventory_page(expected_manifest, 0, index_query::MAX_QUERY_FRAGMENTS).await?;
    let index = page.segments.iter().find(|index| index.uuid == expected_segment)
        .filter(|index| page.next_offset.is_none() && index.results_are_row_addrs()
            && index.supports_eager_remap() && index.base_id.is_none())
        .ok_or_else(|| invalid("BTree remap observer lacks the expected exact successor"))?;
    let files = index.files.as_ref().filter(|files| files.len() == expected.len())
        .ok_or_else(|| invalid("BTree remap observation differs from its exact member count"))?;
    let by_path = expected.iter().map(|member| (member.relative.as_str(), member))
        .collect::<BTreeMap<_, _>>();
    if by_path.len() != expected.len() || expected.iter().try_fold(0u64, |total, member|
        total.checked_add(member.bytes)).is_none_or(|total| total > index_read_budget)
    {
        return Err(invalid("BTree remap observer lacks a bounded, unique member roster"));
    }
    let mut seen = HashSet::new();
    let prefix = format!("_indices/{expected_segment}/");
    for file in files {
        let path = candidate.objects.index_file_path(&candidate.manifest, index, file)?;
        let exact = candidate.objects.require(index.base_id, &path)?;
        let relative = format!("{prefix}{}", file.path);
        let original = by_path.get(relative.as_str())
            .ok_or_else(|| invalid("BTree remap visible member was not in the closed producer roster"))?;
        if file.size_bytes == 0 || exact.size() != file.size_bytes || original.bytes != file.size_bytes
            || !seen.insert(path)
        {
            return Err(invalid("BTree remap provider extent differs from its closed member"));
        }
        let mut sha = Sha256::new();
        let mut bytes = 0u64;
        let mut chunks = exact.stream_range(0..original.bytes, IO_CHUNK).await?;
        while let Some(chunk) = chunks.try_next().await? {
            bytes = bytes.checked_add(chunk.len() as u64).filter(|size| *size <= original.bytes)
                .ok_or_else(|| invalid("BTree remap member exceeded its original extent"))?;
            sha.update(&chunk);
        }
        if bytes != original.bytes || <[u8; 32]>::from(sha.finalize()) != original.sha256 {
            return Err(invalid("BTree remap provider content differs from the original closed member"));
        }
    }
    Ok(())
}

impl SnapshotReadSession {
    /// Prepare under the one original indexed plan. Caller owns its explicit
    /// spill grant and must not invoke a fresh remap for a reserved successor.
    #[allow(dead_code)]
    pub(crate) async fn freeze_recorded_btree_rewrite(
        &self,
        plan: &super::ordinary_compaction::OrdinaryCompactionPlan,
        reopened: &super::ordinary_compaction::ReopenedOrdinaryRewriteStage,
        spill: &FsPath,
        output_bytes: u64,
        output_objects: usize,
        metadata_bytes: u64,
        intent: &str,
        transaction: Uuid,
        timestamp_nanos: u128,
    ) -> Result<(FrozenSnapshotCandidate, PrivateBTreeRemapStage)> {
        let descriptor = plan.descriptor();
        let source = descriptor.indexed_contributor
            .ok_or_else(|| invalid("Missing original planned BTree contributor"))?;
        if !spill.is_absolute() || descriptor.groups.len() != 1
            || output_bytes == 0 || output_bytes > MAX_INDEX_BYTES
            || output_objects == 0 || output_objects > index_query::MAX_QUERY_FRAGMENTS
            || metadata_bytes == 0 || metadata_bytes > self.metadata_budget
        {
            return Err(invalid("Missing bounded original indexed finalization grant"));
        }
        let page = self.index_inventory_page(self.manifest_sha256, 0, index_query::MAX_QUERY_FRAGMENTS).await?;
        if page.next_offset.is_some() {
            return Err(invalid("Original BTree roster exceeds its exact bound"));
        }
        let original = page.segments.iter().find(|index| index.uuid == source)
            .ok_or_else(|| invalid("Missing original BTree contributor in the retained snapshot"))?;
        let proof = self.prove_btree_rewrite_group(original, plan, reopened)?;
        let mut staged = if page.segments.len() == 3 {
            self.consolidate_btree_segments(proof, page.segments, spill, output_bytes, output_objects).await?
        } else {
            self.stage_private_compaction_btree_remap(proof, spill, output_bytes, output_objects).await?
        };
        let candidate = async {
            let (prepared, indices) =
                self.prepare_private_btree_rewrite_manifest(&staged, intent, transaction, timestamp_nanos).await?;
            freeze_prepared_indexed_snapshot(prepared, indices, metadata_bytes).await
        }.await;
        match candidate {
            Ok(frozen) => Ok((frozen, staged)),
            Err(error) => {
                staged.retire()?;
                Err(error)
            }
        }
    }

    /// The SDK remapper only merges compatible vector segments. Independent scalar
    /// remaps would assign the same output fragment to multiple BTree segments.
    /// Instead, build one official BTree over the exact already-settled DATA,
    /// then bind every predecessor to it in the same SDK Rewrite operation.
    async fn consolidate_btree_segments(
        &self, proof: super::ordinary_compaction::IndexedBTreeRewriteProof, original: &[IndexMetadata],
        spill: &FsPath, output_bytes: u64, output_objects: usize,
    ) -> Result<PrivateBTreeRemapStage> {
        use lance_index::{IndexType, scalar::{BuiltinIndexType, ScalarIndexParams}};
        let mut predecessors = original.iter().map(|item| item.uuid).collect::<Vec<_>>();
        predecessors.sort_unstable();
        if predecessors.len() != 3 || predecessors[0] != proof.original_index
            || proof.group.old_fragments.as_slice() != self.manifest.fragments.as_slice()
            || proof.source_sha256 != self.manifest_sha256 || proof.plan_sha256 == [0; 32]
            || proof.attempt.is_nil() || proof.group.new_fragments.is_empty()
        {
            return Err(invalid("BTree consolidation requires all original segments and allocated fragments"));
        }
        let [field] = original[0].fields.as_slice() else {
            return Err(invalid("BTree consolidation requires a single indexed field"));
        };
        let name = &self.manifest.schema.field_by_id(*field)
            .ok_or_else(|| invalid("BTree consolidation lost its original field"))?.name;
        // Read all original scalar populations under the same installed exact owners.
        self.observe_scalar_i64_admitted_coverage(self.manifest_sha256, *field, &predecessors, &[]).await?;
        let mut projection = Manifest::new_from_previous(&self.manifest, self.manifest.schema.clone(),
            Arc::new(proof.group.new_fragments.clone()));
        // This private view is never serialized or published. Keep the same pinned
        // session/version while the SDK evaluates the allocated physical addresses.
        projection.version = self.manifest.version;
        projection.tag = self.manifest.tag.clone();
        projection.reader_feature_flags = self.manifest.reader_feature_flags;
        projection.writer_feature_flags = self.manifest.writer_feature_flags;
        projection.update_max_fragment_id();
        let mut inputs = HashMap::new();
        for file in &proof.rewritten_files {
            if inputs.insert(file.location().clone(), file.clone()).is_some() {
                return Err(invalid("BTree consolidation repeats a settled DATA owner"));
            }
        }
        let mut required = HashSet::new();
        let mut coverage = roaring::RoaringBitmap::new();
        for fragment in &proof.group.new_fragments {
            let id = u32::try_from(fragment.id).map_err(|_| invalid("BTree replacement fragment overflow"))?;
            if !coverage.insert(id) { return Err(invalid("Repeated BTree successor fragment")); }
            let before = required.len();
            for file in fragment.files.iter().filter(|file| file.fields.contains(field)) {
                let path = self.objects.file_path(&projection, file)?;
                if !inputs.contains_key(&path) || !required.insert(path) {
                    return Err(invalid("BTree consolidation lacks its unique settled field carrier"));
                }
            }
            if required.len() == before {
                return Err(invalid("BTree consolidation lacks a field carrier for every fragment"));
            }
        }
        let (mut dataset, read, output) = self.open_sdk_index_overlay(
            projection, inputs, spill, output_bytes, output_objects,
        ).await?;
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
        let physical = dataset.create_index_builder(&[name.as_str()], IndexType::BTree, &params)
            .name(original[0].name.clone()).execute_uncommitted().await?;
        drop(dataset);
        for path in &required {
            if !read.read_selected_bytes(path)? {
                return Err(invalid("SDK did not consume every settled BTree field carrier"));
            }
        }
        let details = physical.index_details.as_ref().filter(|details|
            details.to_msg::<lance_index::pbold::BTreeIndexDetails>().is_ok())
            .ok_or_else(|| invalid("Consolidation did not produce an official BTree"))?;
        if physical.uuid.is_nil() || predecessors.contains(&physical.uuid)
            || physical.fields.as_slice() != [*field] || physical.name != original[0].name
            || !physical.covering_fields.is_empty() || physical.base_id.is_some() || physical.clustering_id.is_some()
            || !physical.metadata.is_empty() || !physical.results_are_row_addrs() || !physical.supports_eager_remap()
            || physical.dataset_version != self.manifest.version || physical.fragment_bitmap.as_ref() != Some(&coverage)
            || Arc::strong_count(&output) != 1
        {
            return Err(invalid("SDK BTree does not match the exact allocated successor row domain"));
        }
        let index = RewrittenIndex {
            old_id: predecessors[0], new_id: physical.uuid,
            new_index_details: details.as_ref().clone(),
            new_index_version: u32::try_from(physical.index_version)
                .map_err(|_| invalid("Invalid consolidated BTree version"))?,
            new_index_files: physical.files,
        };
        let expected_coverage = vec![(index.old_id, coverage)];
        let outputs = self.seal_replacement(&output, &index).await?;
        Ok(PrivateBTreeRemapStage {
            source_sha256: proof.source_sha256, plan_sha256: proof.plan_sha256, attempt: proof.attempt,
            data_members: proof.data_members, field_id: *field, group: proof.group, predecessors,
            expected_coverage, index, outputs, stage: output,
        })
    }

    async fn seal_replacement(&self, output: &Arc<GeneratedStageStore>, index: &RewrittenIndex)
        -> Result<Vec<OfficialIndexOutput>> {
        let sealed = seal_exact_sdk_btree_members(output, index.new_id, index.new_index_files.as_deref())?;
        if sealed.len().checked_add(self.objects.receipts.len())
            .is_none_or(|count| count >= MAX_PARTITION_REQUIREMENTS)
        {
            return Err(invalid("BTree remap exceeds the joined original and output receipt limit"));
        }
        let mut outputs = Vec::with_capacity(sealed.len());
        for (path, bytes) in sealed {
            outputs.push(closed_index_output(output, &path, bytes).await?);
        }
        Ok(outputs)
    }

    /// Stage a replacement of one exact SDK BTree contributor. The original
    /// membership remains selected; output has no provider or catalog owner.
    #[allow(dead_code)]
    pub(super) async fn stage_private_compaction_btree_remap(
        &self, proof: super::ordinary_compaction::IndexedBTreeRewriteProof,
        spill: &FsPath, output_bytes: u64, output_objects: usize,
    ) -> Result<PrivateBTreeRemapStage> {
        use lance::dataset::{index::DatasetIndexRemapperOptions, optimize::IndexRemapperOptions};
        if proof.source_sha256 != self.manifest_sha256 || proof.plan_sha256 == [0; 32] || proof.attempt.is_nil()
            || output_bytes == 0 || output_bytes > MAX_INDEX_BYTES
            || output_objects == 0 || output_objects > index_query::MAX_QUERY_FRAGMENTS
        {
            return Err(invalid("BTree remap differs from its original snapshot or output reservation"));
        }
        let (dataset, source, output) = self.open_private_sdk_btree_stage(spill, output_bytes, output_objects).await?;
        let indices = dataset.load_indices().await?;
        let original = indices.iter().find(|index| index.uuid == proof.original_index)
            .ok_or_else(|| invalid("BTree remap original contributor is not in the immutable snapshot"))?;
        let fragment_id = |fragment: &Fragment| u32::try_from(fragment.id)
            .map_err(|_| invalid("BTree rewrite fragment ID exceeds the SDK address domain"));
        let original_fragments = self.manifest.fragments.iter().map(fragment_id)
            .collect::<Result<roaring::RoaringBitmap>>()?;
        let old_fragments = proof.group.old_fragments.iter().map(fragment_id).collect::<Result<Vec<_>>>()?;
        let new_fragments = proof.group.new_fragments.iter().map(fragment_id).collect::<Result<Vec<_>>>()?;
        let high_water = self.manifest.max_fragment_id().and_then(|id| u32::try_from(id).ok())
            .ok_or_else(|| invalid("BTree rewrite lacks exact prior fragment allocation"))?;
        let coverage_roster = indices.iter().map(|index| {
            if index.name != original.name || index.fields != original.fields || !index.results_are_row_addrs()
                || !index.supports_eager_remap() || !index.covering_fields.is_empty() || index.base_id.is_some()
            {
                return Err(invalid("BTree rewrite requires one exact disjoint logical index roster"));
            }
            let coverage = index.fragment_bitmap.clone()
                .ok_or_else(|| invalid("BTree rewrite has unknown original coverage"))?;
            Ok((index.uuid, coverage))
        }).collect::<Result<Vec<_>>>()?;
        let expected_coverage = super::ordinary_compaction::exact_rewritten_scalar_coverage(
            &original_fragments, &coverage_roster, high_water, &[old_fragments], &[new_fragments],
        )?;
        let old_files = original.files.as_ref().filter(|files| !files.is_empty())
            .ok_or_else(|| invalid("BTree remap original index lacks exact members"))?;
        let mut original_bytes = 0u64;
        let mut paths = HashSet::new();
        for file in old_files {
            let path = self.objects.index_file_path(&self.manifest, original, file)?;
            let exact = self.objects.require(original.base_id, &path)?;
            original_bytes = original_bytes.checked_add(file.size_bytes)
                .filter(|total| *total <= MAX_INDEX_BYTES)
                .ok_or_else(|| invalid("BTree remap original segment exceeds its exact size bound"))?;
            if file.size_bytes == 0 || exact.size() != file.size_bytes || !paths.insert(path)
                || paths.len() > index_query::MAX_QUERY_FRAGMENTS
            {
                return Err(invalid("BTree remap original member roster disagrees with retained receipts"));
            }
        }
        let ids = proof.group.old_fragments.iter().map(|fragment| fragment.id).collect::<Vec<_>>();
        let remapper = DatasetIndexRemapperOptions::default().create_remapper(&dataset).await?
            .ok_or_else(|| invalid("Official SDK declined to remap the selected BTree contributor"))?;
        let result = remapper.remap_indices_with_context(proof.remap, &ids, std::slice::from_ref(&proof.group)).await?;
        drop(remapper);
        drop(dataset);
        let [replacement]: [lance::dataset::optimize::RemappedIndex; 1] = result.try_into()
            .map_err(|_| invalid("Official SDK did not replace exactly the admitted BTree contributor"))?;
        if replacement.old_id != proof.original_index || replacement.new_id.is_nil()
            || indices.iter().any(|index| index.uuid == replacement.new_id)
            || replacement.index_details.to_msg::<lance_index::pbold::BTreeIndexDetails>().is_err()
            || Arc::strong_count(&output) != 1
        {
            return Err(invalid("Official BTree remap output differs from its original candidate owner"));
        }
        let mut consumed = false;
        for path in &paths { consumed |= source.read_selected_bytes(path)?; }
        if !consumed {
            return Err(invalid("Official BTree remap did not read its original index members"));
        }
        let index = lance_table::transaction::RewrittenIndex {
            old_id: replacement.old_id, new_id: replacement.new_id,
            new_index_details: replacement.index_details, new_index_version: replacement.index_version,
            new_index_files: replacement.files,
        };
        let outputs = self.seal_replacement(&output, &index).await?;
        Ok(PrivateBTreeRemapStage {
            source_sha256: proof.source_sha256, plan_sha256: proof.plan_sha256, attempt: proof.attempt,
            predecessors: vec![index.old_id],
            data_members: proof.data_members, field_id: *original.fields.first()
                .ok_or_else(|| invalid("Missing original BTree field"))?,
            group: proof.group, expected_coverage, index, outputs, stage: output,
        })
    }

    /// Materialize the single official rewrite transaction with the remap.
    /// Return the exact index section separately for write and reopen; neither
    /// the staged output nor the SDK builder can advance catalog membership.
    #[allow(dead_code)]
    pub(super) async fn prepare_private_btree_rewrite_manifest(
        &self, staged: &PrivateBTreeRemapStage, intent: &str, transaction_id: Uuid, timestamp_nanos: u128,
    ) -> Result<(crate::write::snapshot_change::PreparedSnapshotChange, Vec<IndexMetadata>)> {
        if staged.source_sha256 != self.manifest_sha256 || staged.plan_sha256 == [0; 32] || staged.attempt.is_nil()
            || self.manifest.version == 0
            || self.manifest.branch.is_some() || !self.manifest.base_paths.is_empty()
            || !self.manifest.uses_stable_row_ids() || self.manifest.index_section.is_none()
            || timestamp_nanos <= self.manifest.timestamp_nanos || transaction_id.is_nil()
            || intent.len() != 64 || !intent.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid("BTree rewrite lacks its exact immutable publication intent"));
        }
        let original_page = self.index_inventory_page(self.manifest_sha256, 0,
            index_query::MAX_QUERY_FRAGMENTS).await?;
        let original = original_page.segments;
        let replacements = staged.replacements();
        let [(anchor, coverage)] = staged.expected_coverage.as_slice() else {
            return Err(invalid("BTree replacement requires exactly one successor coverage"));
        };
        if original_page.next_offset.is_some() || *anchor != staged.index.old_id {
            return Err(invalid("BTree rewrite changed the original raw index roster"));
        }
        let expected = [expected_successor(original, &staged.predecessors, &replacements, coverage.clone())?];
        let operation = Operation::Rewrite {
            groups: vec![staged.group.clone()], rewritten_indices: replacements, frag_reuse_index: None,
        };
        validate_operation(Some(&self.manifest), &operation)?;
        let uuid = transaction_id.hyphenated().to_string();
        let file = format!("{}-{uuid}.txn", self.manifest.version);
        let transaction = TransactionBuilder::new(self.manifest.version, operation)
            .uuid(uuid).tag(Some(intent.to_owned())).build();
        let config = ManifestBuildConfig::new().with_timestamp_nanos(timestamp_nanos)
            .with_use_stable_row_ids(true).with_disable_transaction_file(false);
        let (manifest, indices) =
            transaction.build_manifest(Some(&self.manifest), original.to_vec(), &file, &config)?;
        let old = staged.group.old_fragments.iter().map(|fragment| fragment.id).collect::<HashSet<_>>();
        let expected_fragments = self.manifest.fragments.iter().filter(|item| !old.contains(&item.id))
            .chain(&staged.group.new_fragments).map(|fragment| (fragment.id, fragment))
            .collect::<BTreeMap<_, _>>();
        if indices != expected || manifest.fragments.len() != expected_fragments.len()
            || !manifest.fragments.iter().all(|item| expected_fragments.get(&item.id) == Some(&item))
            || Some(manifest.version) != self.manifest.version.checked_add(1)
            || is_detached_version(manifest.version) || manifest.next_row_id != self.manifest.next_row_id
            || manifest.schema != self.manifest.schema || manifest.schema.metadata != self.manifest.schema.metadata
            || manifest.max_allocated_field_id != self.manifest.max_allocated_field_id
            || manifest.branch != self.manifest.branch || manifest.base_paths != self.manifest.base_paths
            || manifest.config != self.manifest.config || manifest.table_metadata != self.manifest.table_metadata
            || manifest.reader_feature_flags != self.manifest.reader_feature_flags
            || manifest.writer_feature_flags != self.manifest.writer_feature_flags
            || manifest.data_storage_format != self.manifest.data_storage_format
            || manifest.clustering != self.manifest.clustering
            || manifest.max_clustering_id != self.manifest.max_clustering_id
            || manifest.timestamp_nanos != timestamp_nanos || manifest.tag.as_deref() != Some(intent)
            || manifest.transaction_file.as_deref() != Some(file.as_str())
        {
            return Err(invalid("SDK indexed rewrite altered unrelated data or index coverage"));
        }
        let transaction_bytes = pb::Transaction::try_from(&transaction)?.encode_to_vec();
        if transaction_bytes.is_empty() || transaction_bytes.len() as u64 > self.metadata_budget {
            return Err(invalid("Indexed rewrite transaction exceeds its original metadata grant"));
        }
        Ok((crate::write::snapshot_change::PreparedSnapshotChange {
            source_manifest_sha256: self.manifest_sha256, transaction, transaction_bytes, manifest,
            #[cfg(feature = "qualification")]
            files: Vec::new(),
        }, indices))
    }

    /// Freeze the staged index rewrite under its original publication intent.
    /// This still grants neither transfer, independent acceptance nor publish.
    #[allow(dead_code)]
    pub(super) async fn freeze_private_btree_rewrite(
        &self, staged: &PrivateBTreeRemapStage, intent: &str, transaction_id: Uuid, timestamp_nanos: u128,
    ) -> Result<FrozenSnapshotCandidate> {
        let (prepared, indices) =
            self.prepare_private_btree_rewrite_manifest(staged, intent, transaction_id, timestamp_nanos).await?;
        freeze_prepared_indexed_snapshot(prepared, indices, self.metadata_budget).await
    }

}
