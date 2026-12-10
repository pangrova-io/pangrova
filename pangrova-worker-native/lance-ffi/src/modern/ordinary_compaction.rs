//! Private ordinary stable-row compaction candidate. The exact accepted
//! source owner supplies reads; a fresh local per-attempt owner supplies
//! generated data writes. The official SDK plans, executes and builds the
//! single-version rewrite. No provider mutation, publication or GC occurs.
use super::*;
use super::ordinary_compaction_descriptor::{hash_frame, DescriptorBuilder, OriginalGroupFacts};
pub(crate) use super::ordinary_compaction_descriptor::OrdinaryCompactionDescriptor;
use std::path::Path as FsPath;
use async_trait::async_trait;
use futures::{stream::{self, BoxStream}, StreamExt};
use lance::{
    dataset::{builder::DatasetBuilder, optimize::{
        plan_compaction, CompactionMode, CompactionOptions, CompactionPlan, CompactionScope,
        CompactionTask, CompactionTaskKind, RewriteResult, SourceBudgetMode,
    }},
    session::Session, Dataset,
};
use lance_file::{reader::FileReaderOptions, version::{ConcreteFileVersion, LanceFileVersion}};
use lance_table::{
    format::{pb, RowDatasetVersionMeta, RowIdMeta},
    rowids::{read_row_ids, version::read_dataset_versions},
    transaction::{Operation, RewriteGroup, Transaction, TransactionBuilder},
};
use prost::Message;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use crate::{
    modern_managed_read::CatalogReadResolver,
    modern_snapshot_change::{build_ordinary_rewrite, PreparedSnapshotChange},
    private_generated_stage::GeneratedStageStore,
};

const TRANSFER_CHUNK: usize = 64 * 1024;
const MAX_STAGE_OUTPUTS: usize = 256;

/// The private plan retains the original admitted scope, not merely a version number.
pub(crate) struct OrdinaryCompactionPlan {
    authority: SnapshotAuthority,
    source_hash: [u8; 32],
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
    data: Vec<(String, ExactObject)>,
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
        .tag(Some(crate::write_identity::hex_digest(&original_stage)))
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

async fn exact_digest(object: &ExactObject) -> Result<[u8; 32]> {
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

fn denied(message: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "private ordinary compaction",
        source: std::io::Error::other(message).into(),
    }
}

/// The SDK's original table-relative paths are mapped to the isolated stage
/// on writes. Existing inputs are read only by exact receipt; a generated
/// name can never replace an accepted or otherwise unselected source object.
#[derive(Debug)]
struct RewriteStore {
    source: Arc<ExactReadOnlyStore>,
    selected: HashSet<Path>,
    original: HashSet<Path>,
    base: Path,
    output: Arc<GeneratedStageStore>,
}
impl std::fmt::Display for RewriteStore {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("PrivateOrdinaryRewriteStore")
    }
}
impl RewriteStore {
    fn local(&self, location: &Path) -> object_store::Result<Path> {
        if self.original.contains(location) || self.selected.contains(location) {
            return Err(denied("Ordinary rewrite cannot change accepted input"));
        }
        let relative = location.as_ref().strip_prefix(self.base.as_ref())
            .and_then(|suffix| suffix.strip_prefix('/'))
            .and_then(|suffix| suffix.strip_prefix("data/"))
            .filter(|name| !name.is_empty() && !name.contains('/') && name.ends_with(".lance"))
            .ok_or_else(|| denied("SDK file is outside the private rewrite output namespace"))?;
        Ok(self.output.root().clone().join("data").join(relative))
    }
}
#[async_trait]
impl ObjectStore for RewriteStore {
    async fn put_opts(&self, path: &Path, payload: PutPayload, opts: PutOptions) -> object_store::Result<PutResult> {
        self.output.put_opts(&self.local(path)?, payload, opts).await
    }
    async fn put_multipart_opts(&self, path: &Path, opts: PutMultipartOptions)
            -> object_store::Result<Box<dyn MultipartUpload>> {
        self.output.put_multipart_opts(&self.local(path)?, opts).await
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        if self.selected.contains(path) { return self.source.get_opts(path, opts).await; }
        let mut result = self.output.get_opts(&self.local(path)?, opts).await?;
        result.meta.location = path.clone();
        Ok(result)
    }
    fn delete_stream(&self, _: BoxStream<'static, object_store::Result<Path>>)
            -> BoxStream<'static, object_store::Result<Path>> {
        // Even an SDK error cannot delete accepted data. The private owner
        // retains its own generated directory until the local writers join.
        stream::once(async { Err(denied("Rewrite SDK cannot delete source or publish cleanup")) }).boxed()
    }
    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        stream::once(async { Err(denied("Rewrite has no physical directory discovery")) }).boxed()
    }
    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Err(denied("Rewrite has no physical directory discovery"))
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(denied("Rewrite cannot copy source objects"))
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> object_store::Result<()> {
        Err(denied("Rewrite cannot rename source objects"))
    }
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
    let metadata = MetadataReadBudget::new(budget);
    let mut count = 0u64;
    let mut hash = Sha256::new();
    for fragment in fragments {
        let rows = fragment.physical_rows.ok_or_else(|| invalid("Rewrite lacks physical rows"))? as u64;
        if rows == 0 || rows > u32::MAX as u64 || fragment.files.len() != 1
            || fragment.clustering_id.is_some() || !fragment.metadata.is_empty() || !fragment.overlays.is_empty()
            || fragment.files.iter().any(|file| file.base_id.is_some()) {
            return Err(invalid("Rewrite requires ordinary non-overlaid physical fragments"));
        }
        if fragment.files[0].file_version()? != ConcreteFileVersion::V2_0 {
            return Err(invalid("Ordinary rewrite carrier must preserve V2.0"));
        }
        let (Some(RowIdMeta::Inline(ids)), Some(RowDatasetVersionMeta::Inline(created)),
             Some(RowDatasetVersionMeta::Inline(updated))) = (
                fragment.row_id_meta.as_ref(), fragment.created_at_version_meta.as_ref(),
                fragment.last_updated_at_version_meta.as_ref()) else {
            return Err(invalid("Rewrite requires original inline stable row lineage"));
        };
        metadata.charge(ids.len() as u64)?;
        metadata.charge(created.len() as u64)?;
        metadata.charge(updated.len() as u64)?;
        let ids = read_row_ids(ids)?;
        let created = read_dataset_versions(created)?;
        let updated = read_dataset_versions(updated)?;
        if ids.len() != rows || created.len() != rows || updated.len() != rows {
            return Err(invalid("Rewrite lineage differs from physical row counts"));
        }
        let deleted = match fragment.deletion_file.as_ref() {
            Some(deletion) if deletion.base_id.is_none() && deletion.is_inline() =>
                Some(crate::row_visibility::read_manifest_inline_deletion(deletion, rows, version, &metadata)?),
            Some(_) => return Err(invalid("Rewrite requires inline deletion metadata")),
            None => None,
        };
        for (offset, ((id, first), last)) in ids.iter().zip(created.versions()).zip(updated.versions()).enumerate() {
            if id >= high_water || first > last || last > version {
                return Err(invalid("Rewrite contains unallocated stable row or version"));
            }
            if deleted.as_ref().is_some_and(|vector| vector.contains(offset as u32)) { continue; }
            count = count.checked_add(1).ok_or_else(|| invalid("Rewrite visible row count overflow"))?;
            hash.update(id.to_be_bytes());
            hash.update(first.to_be_bytes());
            hash.update(last.to_be_bytes());
        }
    }
    Ok((count, hash.finalize().into()))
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

    async fn rewrite_dataset(&self, owner: Arc<dyn ObjectStore>) -> Result<Dataset> {
        let base = self.objects.root(None)?.clone();
        let resolver = Arc::new(CatalogReadResolver::new(base.clone(), ManifestLocation {
            version: self.manifest.version, path: self.manifest_object.location().clone(),
            size: Some(self.manifest_object.size()), naming_scheme: ManifestNamingScheme::V1,
            e_tag: None, identity: Some(self.membership.id().to_owned()), last_modified: None,
        }));
        let dataset = DatasetBuilder::load_by_uri(
            Arc::new(Session::new(0, self.metadata_budget as usize, Default::default())),
            Some(self.manifest.clone()), Some(FileReaderOptions::default()),
            "pangrova-exact://selected/".to_owned(), Some(self.manifest.version),
            Arc::new(crate::storage_sdk::scoped_lance_store(owner)), base, resolver, None, None,
        ).await?;
        if dataset.version_id() != self.manifest.version || dataset.manifest().tag != self.manifest.tag {
            return Err(invalid("SDK rewrite differs from exact original snapshot"));
        }
        Ok(dataset)
    }

    pub(crate) async fn plan_ordinary_compaction(&self, options: &CompactionOptions)
            -> Result<OrdinaryCompactionPlan> {
        self.require_rewrite_source()?;
        require_options(options, self.row_budget, self.decoded_budget)?;
        self.manifest_object.verify().await?;
        let mut sources = self.objects.receipts.values()
            .map(|object| (object.location().clone(), object.clone())).collect::<HashMap<_, _>>();
        sources.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        let owner = Arc::new(ExactReadOnlyStore::with_inventory(sources, self.metadata_budget)?);
        let dataset = self.rewrite_dataset(owner).await?;
        let sdk = plan_compaction(&dataset, options).await?;
        require_options(sdk.options(), self.row_budget, self.decoded_budget)?;
        if sdk.read_version() != self.manifest.version {
            return Err(invalid("SDK plan differs from its accepted source version"));
        }
        let mut descriptor = DescriptorBuilder::new(self.manifest.version, self.manifest_sha256,
            self.membership.id(), sdk.options(), self.metadata_budget)?;
        let mut selected = HashSet::new();
        for task in sdk.compaction_tasks() {
            let facts = self.require_planned_rewrite(&task)?;
            descriptor.push(&task, facts)?;
            for fragment in &task.task.fragments {
                if !selected.insert(fragment.id) { return Err(invalid("Repeated SDK rewrite source")); }
            }
        }
        Ok(OrdinaryCompactionPlan {
            authority: self.objects.authority.clone(), source_hash: self.manifest_sha256, sdk,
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
        let owner = Arc::new(RewriteStore {
            source: source.clone(), selected, original, base: self.objects.root(None)?.clone(),
            output: output.clone(),
        });
        let dataset = self.rewrite_dataset(owner).await?;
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
            || result.repacked_files.is_some() || result.row_addrs.is_some()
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
            let metadata = crate::control_metadata::observe(output.as_ref(), &path, None).await?;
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
            data.push((relative, file));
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
            for (relative, _) in &stage.data {
                if !new_paths.insert(relative.as_str()) {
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
            manifest: &Manifest) -> Result<()> {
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
            || manifest.max_clustering_id != self.manifest.max_clustering_id || manifest.index_section.is_some() {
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
        let (groups, original_ids) = self.original_rewrite_groups(plan, stages)?;
        let prepared = build_ordinary_rewrite(
            &self.manifest, self.manifest_sha256, groups,
            intent, transaction, timestamp_nanos, self.metadata_budget,
        )?;
        self.require_rewrite_manifest(stages, &original_ids, &prepared.manifest)?;
        Ok(prepared)
    }

    /// Independent exact SDK observation after the final manifest and transaction
    /// have been written, joined, and retained under their original owner. It
    /// never builds another candidate or issues a write or publication.
    pub(crate) async fn observe_ordinary_compaction(&self, plan: &OrdinaryCompactionPlan,
            stages: &[ReopenedOrdinaryRewriteStage], intent: &str, transaction_id: uuid::Uuid,
            timestamp_nanos: u128, candidate_object: ExactObject, candidate_hash: [u8; 32],
            transaction_object: ExactObject, transaction_hash: [u8; 32]) -> Result<ObservedOrdinaryCompaction> {
        let (groups, original_ids) = self.original_rewrite_groups(plan, stages)?;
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
        let expected = TransactionBuilder::new(self.manifest.version, Operation::Rewrite {
            groups, rewritten_indices: vec![], frag_reuse_index: None,
        }).uuid(transaction_id.hyphenated().to_string()).tag(Some(intent.to_owned())).build();
        if pb::Transaction::try_from(&transaction)? != pb::Transaction::try_from(&expected)?
            || actual.timestamp_nanos != timestamp_nanos || actual.tag.as_deref() != Some(intent)
            || actual.transaction_file.as_deref() != Some(transaction_name.as_str()) {
            return Err(invalid("Observed final SDK transaction differs from original settled rewrite groups"));
        }
        self.require_rewrite_manifest(stages, &original_ids, &actual)?;
        let mut new_objects = stages.iter().flat_map(|stage| stage.data.iter().cloned())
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
        let version = actual.version;
        let schema_sha256 = legacy_digest(&Schema::from(&actual.schema))?;
        let candidate = SnapshotReadSession::open(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: intent.to_owned(), schema_sha256,
            },
            version, manifest_sha256: candidate_hash, manifest: candidate_object, dataset_root: root,
            bases: HashMap::new(), objects: receipts,
        }, self.row_budget, self.metadata_budget, self.decoded_budget).await?;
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
