//! Private official full stable-index producer for BTree and explicitly
//! typed single-segment vector/full-text operations. An already admitted retained source
//! owns all reads; an independent bounded local SDK stage owns only its
//! allocated INDEX namespace. No provider write or catalog publication here.
use super::*;
use super::index_query::OfficialSearchKind;
use async_trait::async_trait;
use futures::{stream, StreamExt};
use lance::{
    dataset::builder::DatasetBuilder, index::{DatasetIndexExt, vector::VectorIndexParams}, session::Session,
};
use lance_file::reader::FileReaderOptions;
use lance_index::{IndexType, scalar::{BuiltinIndexType, ScalarIndexParams}};
use lance_table::{
    format::{is_detached_version, pb, ManifestBuildConfig},
    io::commit::write_manifest_file_to_path,
    transaction::{Operation, TransactionBuilder, validate_operation},
};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use prost::Message;
use std::path::Path as FsPath;
use uuid::Uuid;
use crate::{
    modern_managed_read::CatalogReadResolver,
    modern_snapshot_change::FrozenSnapshotCandidate,
    private_generated_stage::GeneratedStageStore,
};

const MAX_INDEX_BYTES: u64 = 64 * 1024 * 1024;
const MAX_METADATA_BYTES: u64 = 8 * 1024 * 1024;
const IO_CHUNK: usize = 64 * 1024;

pub(crate) struct IndexBuildGrant {
    pub(crate) rows: u64,
    pub(crate) field: i32,
    pub(crate) field_name: String,
    pub(crate) index_name: String,
    pub(crate) index_uuid: Uuid,
    pub(crate) transaction_uuid: Uuid,
    pub(crate) intent: String,
    pub(crate) timestamp_nanos: u128,
    pub(crate) output_bytes: u64,
    pub(crate) output_objects: usize,
    pub(crate) metadata_bytes: u64,
}

/// The existing scalar command remains an explicit BTree caller of the same
/// bounded physical owner. Its persisted typed wire is unchanged.
pub(crate) type ScalarBuildGrant = IndexBuildGrant;

#[derive(Clone, Copy)]
enum IndexBuildKind { ScalarI64, Search(OfficialSearchKind) }

pub(crate) struct OfficialIndexOutput {
    pub(crate) relative: String,
    pub(crate) sha256: [u8; 32],
    pub(crate) object: ExactObject,
}
impl OfficialIndexOutput {
    pub(crate) fn size(&self) -> u64 { self.object.size() }
    pub(crate) async fn chunks(&self) -> Result<BoxStream<'static, object_store::Result<bytes::Bytes>>> {
        Ok(self.object.stream_range(0..self.object.size(), IO_CHUNK).await?)
    }
}

pub(crate) struct OfficialIndexStage {
    pub(crate) frozen: FrozenSnapshotCandidate,
    pub(crate) index: IndexMetadata,
    pub(crate) rows: u64,
    outputs: Vec<OfficialIndexOutput>,
    owner: Arc<GeneratedStageStore>,
}
pub(crate) type ScalarIndexStage = OfficialIndexStage;

impl OfficialIndexStage {
    pub(crate) fn outputs(&self) -> &[OfficialIndexOutput] { &self.outputs }

    // Private spill ownership ends only after original transfers join.
    // This cannot acknowledge any destination or publish a version.
    pub(crate) fn retire(&mut self) -> Result<()> {
        if Arc::strong_count(&self.owner) != self.outputs.len() + 1 {
            return Err(invalid("Scalar stage transfers have not joined"));
        }
        self.owner.retire().map_err(invalid)?;
        self.outputs.clear();
        Ok(())
    }
}

fn denied(message: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "private official index",
        source: std::io::Error::other(message).into(),
    }
}

/// Routes official SDK reads to the original admitted immutable inventory
/// and writes to one private local stage. The SDK never lists source storage:
/// its only permitted listing is that same newly allocated index directory.
#[derive(Debug)]
struct IndexBuildStore {
    source: Arc<ExactReadOnlyStore>,
    selected: HashSet<Path>,
    base: Path,
    index_root: Path,
    second_root: Option<Path>,
    output: Arc<GeneratedStageStore>,
}
impl std::fmt::Display for IndexBuildStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivateOfficialIndexBuildStore")
    }
}
impl IndexBuildStore {
    fn in_index_scope(&self, path: &Path) -> bool {
        path.prefix_matches(&self.index_root)
            || self.second_root.as_ref().is_some_and(|root| path.prefix_matches(root))
    }

    fn local(&self, path: &Path) -> object_store::Result<Path> {
        if !self.in_index_scope(path) || self.selected.contains(path) {
            return Err(denied("Scalar stage cannot change or discover original objects"));
        }
        let relative = path.as_ref().strip_prefix(self.base.as_ref())
            .and_then(|suffix| suffix.strip_prefix('/'))
            .ok_or_else(|| denied("Scalar stage output path is outside its original table root"))?;
        Ok(Path::from_iter(self.output.root().parts().chain(Path::parse(relative)?.parts())))
    }
    fn original(&self, local: &Path) -> object_store::Result<Path> {
        let relative = self.output.relative(local)?;
        let path = Path::from_iter(self.base.parts().chain(Path::parse(&relative)?.parts()));
        if !self.in_index_scope(&path) {
            return Err(denied("SDK listing returned an unallocated index path"));
        }
        Ok(path)
    }
}
#[async_trait]
impl ObjectStore for IndexBuildStore {
    async fn put_opts(&self, path: &Path, payload: PutPayload, opts: PutOptions)
        -> object_store::Result<PutResult> {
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
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let Some(prefix) = prefix else {
            return stream::once(async { Err(denied("Scalar stage cannot list a source")) }).boxed();
        };
        let local = match self.local(prefix) {
            Ok(local) => local,
            Err(error) => return stream::once(async { Err(error) }).boxed(),
        };
        // Capture only immutable root values; the SDK retains this store while
        // reading its private output listing and seals after it is dropped.
        let local_root = self.output.root().clone();
        let base = self.base.clone();
        let allowed = self.index_root.clone();
        let second = self.second_root.clone();
        self.output.list(Some(&local)).map(move |entry| {
            let mut item = entry?;
            let relative = item.location.as_ref().strip_prefix(local_root.as_ref())
                .and_then(|value| value.strip_prefix('/'))
                .ok_or_else(|| denied("Scalar stage listed an unrelated object"))?;
            item.location = Path::from_iter(base.parts().chain(Path::parse(relative)?.parts()));
            if !item.location.prefix_matches(&allowed)
                && !second.as_ref().is_some_and(|root| item.location.prefix_matches(root)) {
                return Err(denied("Scalar stage listed an unrelated index"));
            }
            Ok(item)
        }).boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let prefix = prefix.ok_or_else(|| denied("Scalar stage cannot list a source"))?;
        let mut result = self.output.list_with_delimiter(Some(&self.local(prefix)?)).await?;
        for object in &mut result.objects {
            object.location = self.original(&object.location)?;
        }
        result.common_prefixes = result.common_prefixes.iter().map(|path| self.original(path))
            .collect::<object_store::Result<Vec<_>>>()?;
        Ok(result)
    }
    fn delete_stream(&self, _: BoxStream<'static, object_store::Result<Path>>)
        -> BoxStream<'static, object_store::Result<Path>> {
        stream::once(async { Err(denied("Scalar producer cannot delete original objects")) }).boxed()
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(denied("Scalar producer cannot copy original objects"))
    }
    async fn rename_opts(&self, _: &Path, _: &Path, _: RenameOptions) -> object_store::Result<()> {
        Err(denied("Scalar producer cannot rename original objects"))
    }
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty() && value.len() <= 8192 &&
        value.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

impl SnapshotReadSession {
    async fn require_index_build(&self, grant: &IndexBuildGrant, kind: IndexBuildKind) -> Result<Vec<u32>> {
        use index_query::{MAX_QUERY_FRAGMENTS, MAX_QUERY_ROWS, STABLE_IDENTITY_ROW_BYTES};
        self.require_complete_mutation_scope()?;
        if grant.rows == 0 || grant.rows > self.row_budget.min(MAX_QUERY_ROWS)
            || self.manifest.fragments.is_empty() || self.manifest.fragments.len() > MAX_QUERY_FRAGMENTS
            || !self.manifest.uses_non_reusable_field_ids()
            || !self.manifest_inline_visibility
            || self.manifest.fragments.iter().any(|fragment| fragment.deletion_file.is_some())
            || (self.manifest.reader_feature_flags | self.manifest.writer_feature_flags)
                & (lance_table::feature_flags::FLAG_FRAG_REUSE_WITH_STABLE_ROW_IDS
                    | lance_table::feature_flags::FLAG_FRAGMENT_REUSE_INDEX) != 0
            || grant.field < 0 || !valid_identifier(&grant.field_name) || !valid_identifier(&grant.index_name)
            || grant.index_uuid.is_nil() || grant.transaction_uuid.is_nil()
            || grant.index_uuid == grant.transaction_uuid
            || grant.intent.len() != 64 || !grant.intent.bytes().all(|byte|
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            || grant.timestamp_nanos <= self.manifest.timestamp_nanos
            || grant.output_bytes == 0 || grant.output_bytes > MAX_INDEX_BYTES
            || grant.output_objects == 0 || grant.output_objects > MAX_PARTITION_REQUIREMENTS
            || grant.metadata_bytes == 0 || grant.metadata_bytes > self.metadata_budget.min(MAX_METADATA_BYTES)
            || (grant.rows as usize).checked_mul(STABLE_IDENTITY_ROW_BYTES)
                .is_none_or(|bytes| bytes >= self.decoded_budget)
        {
            return Err(invalid("Scalar build exceeds its original complete stable-row grant"));
        }
        let field = self.manifest.schema.fields.iter().find(|field| field.id == grant.field)
            .ok_or_else(|| invalid("Scalar field is absent from the original accepted schema"))?;
        if field.name != grant.field_name {
            return Err(invalid("Official index field differs from its original stable field ID"));
        }
        let schema = self.schema();
        let arrow = schema.field_with_name(&field.name)?;
        match kind {
            IndexBuildKind::ScalarI64 if arrow.data_type() != &DataType::Int64 =>
                return Err(invalid("Scalar build requires its original exact i64 field")),
            IndexBuildKind::Search(search) => search.require_field(arrow)?,
            _ => {}
        }
        let mut rows = 0u64;
        let mut fragments = Vec::with_capacity(self.manifest.fragments.len());
        for fragment in self.manifest.fragments.iter() {
            let count = fragment.physical_rows.ok_or_else(|| invalid("Original scalar fragment lacks rows"))? as u64;
            rows = rows.checked_add(count).ok_or_else(|| invalid("Scalar physical row count overflow"))?;
            fragments.push(u32::try_from(fragment.id)
                .map_err(|_| invalid("Scalar fragment ID exceeds official coverage"))?);
        }
        if rows != grant.rows || self.stable_scope().await?.visible_rows() != rows {
            return Err(invalid("Scalar build differs from its original physical and stable populations"));
        }
        Ok(fragments)
    }

    /// Official SDK only prepares a segment. No high-level committed create
    /// index or latest resolution is permitted. The original V320 owner
    /// receives actual immutable member facts and later performs publication.
    pub(crate) async fn prepare_scalar_index(&self, grant: &ScalarBuildGrant, spill: &FsPath,
        second: Option<Uuid>) -> Result<ScalarIndexStage> {
        self.prepare_index(grant, IndexBuildKind::ScalarI64, spill, second).await
    }

    pub(crate) async fn prepare_official_search_index(
        &self, grant: &IndexBuildGrant, kind: OfficialSearchKind, spill: &FsPath,
    ) -> Result<OfficialIndexStage> {
        self.prepare_index(grant, IndexBuildKind::Search(kind), spill, None).await
    }

    async fn prepare_index(&self, grant: &IndexBuildGrant, kind: IndexBuildKind, spill: &FsPath,
        second: Option<Uuid>) -> Result<OfficialIndexStage> {
        let fragments = self.require_index_build(grant, kind).await?;
        if second.is_some_and(|id| id.is_nil() || id == grant.index_uuid || id == grant.transaction_uuid
            || !matches!(kind, IndexBuildKind::ScalarI64) || fragments.len() != 2)
        {
            return Err(invalid("Two scalar contributors require distinct IDs and two original fragments"));
        }
        self.manifest_object.verify().await?;
        let mut sources = self.objects.receipts.values()
            .map(|object| (object.location().clone(), object.clone())).collect::<HashMap<_, _>>();
        sources.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        let selected = sources.keys().cloned().collect();
        let source = Arc::new(ExactReadOnlyStore::with_inventory(sources, self.metadata_budget)?);
        let base = self.objects.root(None)?.clone();
        let output = match kind {
            IndexBuildKind::ScalarI64 => GeneratedStageStore::new_scalar_index(
                spill, grant.output_bytes, grant.output_objects, grant.index_uuid, second),
            IndexBuildKind::Search(OfficialSearchKind::IvfFlatL2 { .. }) =>
                GeneratedStageStore::new_ivf_flat_index(spill, grant.output_bytes, grant.output_objects,
                    grant.index_uuid),
            IndexBuildKind::Search(OfficialSearchKind::Utf8Bm25SimpleEnglishV15) =>
                GeneratedStageStore::new_inverted_index(spill, grant.output_bytes, grant.output_objects,
                    grant.index_uuid),
        }.map_err(invalid)?;
        let index_root = base.clone().join("_indices").join(grant.index_uuid.to_string());
        let second_root = second.map(|id| base.clone().join("_indices").join(id.to_string()));
        let owner = Arc::new(IndexBuildStore {
            source: source.clone(), selected, base: base.clone(), index_root, second_root,
            output: output.clone(),
        });
        let resolver = Arc::new(CatalogReadResolver::new(base.clone(), ManifestLocation {
            version: self.manifest.version, path: self.manifest_object.location().clone(),
            size: Some(self.manifest_object.size()), naming_scheme: ManifestNamingScheme::V1,
            e_tag: None, identity: Some(self.membership.id().to_owned()), last_modified: None,
        }));
        let mut dataset = DatasetBuilder::load_by_uri(
            Arc::new(Session::new(0, self.metadata_budget as usize, Default::default())),
            Some(self.manifest.clone()), Some(FileReaderOptions::default()),
            "pangrova-exact://selected/".to_owned(), Some(self.manifest.version),
            Arc::new(crate::storage_sdk::scoped_lance_store(owner)), base, resolver, None, None,
        ).await?;
        if dataset.version_id() != self.manifest.version || dataset.manifest().tag != self.manifest.tag {
            return Err(invalid("Scalar SDK build differs from its original accepted snapshot"));
        }
        source.allow_data_reads();
        if let IndexBuildKind::Search(search) = kind {
            // Prove the actual original admitted feature/UTF8 values before
            // invoking the official writer. This owns the stable row domain;
            // neither an index declaration nor a generic Artifact is a source.
            self.read_official_search_source(&dataset, &grant.field_name, search, grant.rows).await?;
        }
        let mut segments = Vec::with_capacity(if second.is_some() { 2 } else { 1 });
        // The previously allocated primary ID remains the request and stage ID.
        // Its ordering relative to a second UUID only determines which original
        // fragment it owns, not whether the invocation is admitted.
        let primary_position = usize::from(second.is_some_and(|id| id < grant.index_uuid));
        let index = match kind {
            IndexBuildKind::ScalarI64 => {
                let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
                let columns = [grant.field_name.as_str()];
                let mut first = dataset.create_index_builder(&columns, IndexType::BTree, &params)
                    .name(grant.index_name.clone()).index_uuid(grant.index_uuid);
                if second.is_some() { first = first.fragments(vec![fragments[primary_position]]); }
                first.execute_uncommitted().await?
            }
            IndexBuildKind::Search(OfficialSearchKind::IvfFlatL2 { .. }) => {
                let metric = "l2".try_into()
                    .map_err(|error| invalid(format!("Official L2 metric unavailable: {error}")))?;
                let params = VectorIndexParams::ivf_flat(1, metric);
                dataset.create_index_builder(&[grant.field_name.as_str()], IndexType::Vector, &params)
                    .name(grant.index_name.clone()).index_uuid(grant.index_uuid).execute_uncommitted().await?
            }
            IndexBuildKind::Search(OfficialSearchKind::Utf8Bm25SimpleEnglishV15) => {
                let memory_limit_mb = (self.decoded_budget / 4 / (1024 * 1024)) as u64;
                if memory_limit_mb == 0 {
                    return Err(invalid("Official BM25 build lacks its original decoded memory grant"));
                }
                let params = OfficialSearchKind::bm25_params().num_workers(1).memory_limit_mb(memory_limit_mb);
                dataset.create_index_builder(&[grant.field_name.as_str()], IndexType::Inverted, &params)
                    .name(grant.index_name.clone()).index_uuid(grant.index_uuid).execute_uncommitted().await?
            }
        };
        if let Some(id) = second {
            let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
            let index = dataset.create_index_builder(&[grant.field_name.as_str()], IndexType::BTree, &params)
                .name(grant.index_name.clone()).index_uuid(id).fragments(vec![fragments[1 - primary_position]])
                .execute_uncommitted().await?;
            segments.push(index);
        }
        drop(dataset);
        // Exact field data carriers must have actually been consumed by the
        // SDK; the complete source remains retained, not all unrelated fields.
        for fragment in self.manifest.fragments.iter() {
            let relevant = fragment.files.iter().filter(|file| file.fields.contains(&grant.field));
            let mut consumed = false;
            for file in relevant {
                let exact = self.objects.file(&self.manifest, file)?;
                consumed |= source.read_selected_bytes(exact.location())?;
            }
            if !consumed { return Err(invalid("Scalar SDK did not consume its original field carrier")); }
        }
        segments.insert(0, index.clone());
        if second.is_some() {
            segments.sort_unstable_by_key(|segment| segment.uuid);
            for (segment, fragment) in segments.iter().zip(&fragments) {
                if segment.fragment_bitmap.as_ref().is_none_or(|coverage|
                    coverage.len() != 1 || !coverage.contains(*fragment))
                {
                    return Err(invalid("Scalar SDK contributor differs from its allocated original fragment"));
                }
            }
        } else {
            require_index(&index, grant, self.manifest.version, &fragments, kind)?;
        }
        if Arc::strong_count(&output) != 1 {
            return Err(invalid("Scalar SDK output owner did not join"));
        }
        let inventory = match kind {
            IndexBuildKind::ScalarI64 => output.seal_scalar_index(grant.index_uuid, second)?,
            IndexBuildKind::Search(OfficialSearchKind::IvfFlatL2 { .. }) =>
                output.seal_ivf_flat_index(grant.index_uuid)?,
            IndexBuildKind::Search(OfficialSearchKind::Utf8Bm25SimpleEnglishV15) =>
                output.seal_inverted_index(grant.index_uuid)?,
        };
        let mut expected = BTreeMap::new();
        for segment in &segments {
            let index_prefix = format!("_indices/{}/", segment.uuid.hyphenated());
            for member in segment.files.as_ref().ok_or_else(|| invalid("Scalar SDK index has no closed files"))? {
                let relative = Path::parse(&format!("{index_prefix}{}", member.path))?;
                let local = Path::from_iter(output.root().parts().chain(relative.parts()));
                if expected.insert(local, member.size_bytes).is_some() || member.size_bytes == 0 {
                    return Err(invalid("Scalar SDK repeated a closed index member"));
                }
            }
        }
        if expected != inventory || inventory.len().checked_add(self.objects.receipts.len())
            .is_none_or(|count| count >= MAX_PARTITION_REQUIREMENTS) {
            return Err(invalid("Scalar SDK declarations differ from their closed original stage"));
        }
        let mut outputs = Vec::with_capacity(inventory.len());
        for (path, size) in inventory {
            let metadata = crate::control_metadata::observe(output.as_ref(), &path, None).await?;
            if metadata.size != size { return Err(invalid("Closed scalar output differs from its original stage size")); }
            let exact = ExactObject::new(output.clone(), metadata, IO_CHUNK)?;
            let mut seen = 0u64;
            let mut digest = Sha256::new();
            let mut chunks = exact.stream_range(0..size, IO_CHUNK).await?;
            while let Some(chunk) = chunks.try_next().await? {
                seen = seen.checked_add(chunk.len() as u64).ok_or_else(|| invalid("Scalar output size overflow"))?;
                digest.update(chunk);
            }
            if seen != size { return Err(invalid("Closed scalar output is incomplete")); }
            outputs.push(OfficialIndexOutput { relative: output.relative(&path)?, sha256: digest.finalize().into(), object: exact });
        }
        let frozen = freeze_index_candidate(&self.manifest, self.manifest_sha256, &segments, grant, kind).await?;
        Ok(OfficialIndexStage { frozen, index, rows: grant.rows, outputs, owner: output })
    }
}

fn require_index(index: &IndexMetadata, grant: &IndexBuildGrant, source_version: u64, fragments: &[u32],
    kind: IndexBuildKind) -> Result<()> {
    let coverage = index.fragment_bitmap.as_ref().ok_or_else(|| invalid("Scalar SDK coverage is absent"))?;
    if index.uuid != grant.index_uuid || coverage.len() != fragments.len() as u64
        || fragments.iter().any(|id| !coverage.contains(*id))
    {
        return Err(invalid("Official SDK metadata differs from its original index ID or full coverage"));
    }
    require_index_metadata(index, grant, source_version, kind)
}

fn require_index_metadata(index: &IndexMetadata, grant: &IndexBuildGrant, source_version: u64,
    kind: IndexBuildKind) -> Result<()> {
    if index.name != grant.index_name || index.fields.as_slice() != [grant.field]
        || !index.covering_fields.is_empty() || index.dataset_version != source_version || index.base_id.is_some()
        || index.clustering_id.is_some() || !index.metadata.is_empty()
    {
        return Err(invalid("Official SDK metadata differs from its exact original full index cohort"));
    }
    match kind {
        IndexBuildKind::ScalarI64 => {
            let details = index.index_details.as_ref().ok_or_else(|| invalid("Missing BTree metadata"))?;
            details.to_msg::<lance_index::pbold::BTreeIndexDetails>()
                .map_err(|error| invalid(error.to_string()))?;
            if !index.results_are_row_addrs() {
                return Err(invalid("Scalar SDK metadata differs from its original BTree row domain"));
            }
        }
        IndexBuildKind::Search(search) => search.require_metadata(index)?,
    }
    Ok(())
}

fn expected_writer_flags(original: &Manifest, index: &IndexMetadata) -> u64 {
    if index.results_are_row_addrs() {
        original.writer_feature_flags | lance_table::feature_flags::FLAG_ROW_ADDR_INDICES
    } else {
        original.writer_feature_flags
    }
}

// A frozen candidate is one transaction, not a series of per-segment
// publications. Only the bounded B-tree cohort can carry two contributors;
// the union must be exactly the original physical scope, with no overlap.
fn require_frozen_index_roster(original: &Manifest, segments: &[IndexMetadata],
    grant: &IndexBuildGrant, kind: IndexBuildKind) -> Result<()> {
    if !matches!(segments.len(), 1 | 2)
        || (segments.len() == 2 && !matches!(kind, IndexBuildKind::ScalarI64))
        || !segments.iter().any(|segment| segment.uuid == grant.index_uuid)
        || segments.windows(2).any(|pair| pair[0].uuid >= pair[1].uuid)
    {
        return Err(invalid("Official candidate index roster differs from its admitted cohort"));
    }
    let mut remaining = original.fragments.iter()
        .map(|fragment| u32::try_from(fragment.id))
        .collect::<std::result::Result<HashSet<_>, _>>()
        .map_err(|_| invalid("Original fragment ID exceeds official coverage"))?;
    for segment in segments {
        require_index_metadata(segment, grant, original.version, kind)?;
        if segment.uuid.is_nil() || segment.uuid == grant.transaction_uuid {
            return Err(invalid("Official candidate lacks distinct segment and transaction IDs"));
        }
        let coverage = segment.fragment_bitmap.as_ref()
            .filter(|coverage| !coverage.is_empty())
            .ok_or_else(|| invalid("Official candidate segment has no original fragment coverage"))?;
        for fragment in coverage.iter() {
            if !remaining.remove(&fragment) {
                return Err(invalid("Official candidate index coverage overlaps or names a foreign fragment"));
            }
        }
    }
    if !remaining.is_empty() {
        return Err(invalid("Official candidate index coverage is incomplete"));
    }
    Ok(())
}

async fn freeze_index_candidate(original: &Manifest, original_sha256: [u8; 32], segments: &[IndexMetadata],
    grant: &IndexBuildGrant, kind: IndexBuildKind) -> Result<FrozenSnapshotCandidate> {
    require_frozen_index_roster(original, segments, grant, kind)?;
    let next_version = original.version.checked_add(1).filter(|version| !is_detached_version(*version))
        .ok_or_else(|| invalid("Scalar candidate version overflow"))?;
    let operation = Operation::CreateIndex { new_indices: segments.to_vec(), removed_indices: vec![] };
    validate_operation(Some(original), &operation)?;
    let transaction_uuid = grant.transaction_uuid.hyphenated().to_string();
    let transaction_file = format!("{}-{transaction_uuid}.txn", original.version);
    let transaction = TransactionBuilder::new(original.version, operation)
        .uuid(transaction_uuid.clone()).tag(Some(grant.intent.clone())).build();
    let config = ManifestBuildConfig::new().with_timestamp_nanos(grant.timestamp_nanos)
        .with_use_stable_row_ids(true).with_disable_transaction_file(false);
    let (mut candidate, indices) = transaction.build_manifest(Some(original), vec![], &transaction_file, &config)?;
    if indices.as_slice() != segments || candidate.version != next_version
        || candidate.schema.fields != original.schema.fields || candidate.schema.metadata != original.schema.metadata
        || candidate.fragments != original.fragments || candidate.next_row_id != original.next_row_id
        || candidate.max_fragment_id != original.max_fragment_id
        || candidate.max_allocated_field_id != original.max_allocated_field_id
        || candidate.reader_feature_flags != original.reader_feature_flags
        || candidate.writer_feature_flags !=
            expected_writer_flags(original, &segments[0])
        || candidate.branch != original.branch || candidate.base_paths != original.base_paths
        || candidate.config != original.config || candidate.table_metadata != original.table_metadata
        || candidate.data_storage_format != original.data_storage_format
        || candidate.clustering != original.clustering || candidate.max_clustering_id != original.max_clustering_id
        || candidate.timestamp_nanos != grant.timestamp_nanos || candidate.tag.as_ref() != Some(&grant.intent)
        || candidate.transaction_file.as_ref() != Some(&transaction_file)
    {
        return Err(invalid("Official scalar index transaction changed original snapshot data or identity"));
    }
    let transaction_bytes = pb::Transaction::try_from(&transaction)?.encode_to_vec();
    let remaining = grant.metadata_bytes.checked_sub(transaction_bytes.len() as u64)
        .filter(|bytes| *bytes > 0).ok_or_else(|| invalid("Scalar candidate metadata exceeds its grant"))?;
    let path = Path::from("scalar-candidate.manifest");
    let store = Arc::new(crate::physical_stage::BoundedStore::private_metadata(path.clone(), remaining));
    let sdk = crate::storage_sdk::scoped_lance_store(store.clone());
    let written = write_manifest_file_to_path(&sdk, &mut candidate, Some(indices), &path,
        Some(lance_table::format::Transaction::try_from(&transaction)?)).await?;
    let size = store.head(&path).await?.size;
    if size == 0 || size > remaining || size != written.size as u64 {
        return Err(invalid("Official scalar metadata differs from its closed extent"));
    }
    let reopened = read_manifest(&sdk, &path, Some(size)).await?;
    let location = ManifestLocation {
        version: next_version, path: path.clone(), size: Some(size), naming_scheme: ManifestNamingScheme::V1,
        e_tag: None, identity: Some(grant.intent.clone()), last_modified: None,
    };
    let reopened_indices = read_manifest_indexes(&sdk, &location, &reopened).await?;
    // Lance persists index creation time at millisecond resolution.
    // Compare all persisted fields using the SDK's protobuf representation.
    let same_roster = reopened_indices.len() == segments.len() && reopened_indices.iter().zip(segments)
        .all(|(actual, expected)| pb::IndexMetadata::from(actual) == pb::IndexMetadata::from(expected));
    if !same_roster || reopened.version != candidate.version
        || reopened.tag != candidate.tag || reopened.transaction_file != candidate.transaction_file
        || reopened.schema.fields != candidate.schema.fields || reopened.schema.metadata != candidate.schema.metadata
        || reopened.fragments != candidate.fragments || reopened.next_row_id != candidate.next_row_id
        || reopened.timestamp_nanos != candidate.timestamp_nanos
        || reopened.reader_feature_flags != candidate.reader_feature_flags
        || reopened.writer_feature_flags != candidate.writer_feature_flags
        || reopened.max_allocated_field_id != candidate.max_allocated_field_id
        || reopened.max_fragment_id != candidate.max_fragment_id
        || reopened.branch != candidate.branch || reopened.base_paths != candidate.base_paths
        || reopened.config != candidate.config || reopened.table_metadata != candidate.table_metadata
        || reopened.data_storage_format != candidate.data_storage_format
        || reopened.clustering != candidate.clustering || reopened.max_clustering_id != candidate.max_clustering_id
    {
        return Err(invalid("Official scalar manifest reopen differs from its prepared segment"));
    }
    let bytes = store.get(&path).await?.bytes().await?;
    if bytes.len() as u64 != size { return Err(invalid("Scalar manifest readback extent differs")); }
    Ok(FrozenSnapshotCandidate {
        source_manifest_sha256: original_sha256,
        candidate_manifest_sha256: Sha256::digest(&bytes).into(),
        transaction_sha256: Sha256::digest(&transaction_bytes).into(),
        version: next_version, publication_intent_id: grant.intent.clone(),
        transaction_uuid, transaction_file, transaction_bytes, manifest_bytes: bytes.to_vec(),
    })
}

#[cfg(test)]
pub(crate) async fn exercise_private_two_contributor_stage(source: &SnapshotReadSession, spill: &FsPath) {
    // Preserve the primary identity even when the second UUID sorts first.
    let first = Uuid::from_u128(2);
    let second = Uuid::from_u128(1);
    let mut grant = IndexBuildGrant {
        rows: 4,
        field: source.manifest.schema.fields.iter().find(|field| field.name == "key").unwrap().id,
        field_name: "key".to_owned(),
        index_name: "key_index".to_owned(),
        index_uuid: first,
        transaction_uuid: Uuid::from_u128(3),
        intent: "b".repeat(64),
        timestamp_nanos: source.manifest.timestamp_nanos + 1_000_000,
        output_bytes: MAX_INDEX_BYTES,
        output_objects: MAX_PARTITION_REQUIREMENTS,
        metadata_bytes: MAX_METADATA_BYTES,
    };
    let mut stage = source.prepare_index(&grant, IndexBuildKind::ScalarI64, spill, Some(second)).await.unwrap();
    assert_eq!(stage.rows, 4);
    assert_eq!(stage.index.uuid, first);
    let member_count = stage.outputs().len();
    assert!(member_count >= 2);
    for id in [first, second] {
        let prefix = format!("_indices/{}/", id.hyphenated());
        assert!(stage.outputs().iter().any(|file| file.relative.starts_with(&prefix)));
    }
    let tx = lance_table::transaction::Transaction::try_from(
        pb::Transaction::decode(stage.frozen.transaction_bytes.as_slice()).unwrap()).unwrap();
    assert!(matches!(tx.operation, Operation::CreateIndex { new_indices, removed_indices }
        if removed_indices.is_empty()
            && new_indices.iter().map(|index| index.uuid).eq([second, first])));
    let storage: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
    let root = source.objects.root(None).unwrap().clone();
    let mut receipts = source.objects.receipts.clone();
    for file in stage.outputs() {
        let mut stream = file.chunks().await.unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.try_next().await.unwrap() { bytes.extend_from_slice(&chunk); }
        assert_eq!(bytes.len() as u64, file.size());
        assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), file.sha256);
        let path = Path::from_iter(root.parts().chain(Path::parse(&file.relative).unwrap().parts()));
        storage.put(&path, bytes.into()).await.unwrap();
        let meta = crate::control_metadata::observe(storage.as_ref(), &path, None).await.unwrap();
        assert!(receipts.insert((None, path), ExactObject::new(storage.clone(), meta, IO_CHUNK).unwrap()).is_none());
    }
    let transaction_path = root.clone().join("_transactions").join(stage.frozen.transaction_file.as_str());
    storage.put(&transaction_path, stage.frozen.transaction_bytes.clone().into()).await.unwrap();
    let tx_meta = crate::control_metadata::observe(storage.as_ref(), &transaction_path, None).await.unwrap();
    let transaction = ExactObject::new(storage.clone(), tx_meta, IO_CHUNK).unwrap();
    let manifest_path = root.clone().join("_pangrova").join("prepared").join(format!("{}.manifest", grant.intent));
    storage.put(&manifest_path, stage.frozen.manifest_bytes.clone().into()).await.unwrap();
    let manifest_meta = crate::control_metadata::observe(storage.as_ref(), &manifest_path, None).await.unwrap();
    let exact_manifest = ExactObject::new(storage.clone(), manifest_meta, IO_CHUNK).unwrap();
    let candidate = SnapshotReadSession::open(SnapshotReadInput {
        membership: ReadMembership::CatalogV1 { id: grant.intent.clone(),
            schema_sha256: legacy_digest(&source.schema()).unwrap() },
        version: stage.frozen.version, manifest_sha256: stage.frozen.candidate_manifest_sha256,
        manifest: exact_manifest, dataset_root: root, bases: HashMap::new(), objects: receipts,
    }, source.row_budget, source.metadata_budget, source.decoded_budget).await.unwrap();
    let transaction_sha = stage.frozen.transaction_sha256;
    stage.retire().unwrap();
    drop(stage);
    let kind = IndexBuildKind::ScalarI64;
    assert_eq!(observe_index_candidate(source, &candidate, &transaction, transaction_sha,
        &grant, kind, Some(second)).await.unwrap(), grant.rows);
    assert!(observe_index_candidate(source, &candidate, &transaction, transaction_sha,
        &grant, kind, None).await.is_err());
    assert!(observe_index_candidate(source, &candidate, &transaction, [0; 32],
        &grant, kind, Some(second)).await.is_err());

    // An individually successful first segment cannot reserve the same
    // object allowance a second time.
    grant.output_objects = member_count - 1;
    assert!(source.prepare_index(&grant, IndexBuildKind::ScalarI64, spill, Some(second)).await.is_err());
}

#[cfg(test)]
pub(crate) async fn exercise_frozen_scalar_roster(original: &Manifest, segments: &[IndexMetadata]) {
    let mut ordered = segments.to_vec();
    ordered.sort_unstable_by_key(|index| index.uuid);
    assert_eq!(ordered.len(), 2);
    let grant = IndexBuildGrant {
        rows: 4,
        field: ordered[0].fields[0],
        field_name: "key".to_owned(),
        index_name: "key_index".to_owned(),
        index_uuid: ordered[0].uuid,
        transaction_uuid: Uuid::new_v4(),
        intent: "b".repeat(64),
        timestamp_nanos: original.timestamp_nanos + 1_000_000,
        output_bytes: MAX_INDEX_BYTES,
        output_objects: MAX_PARTITION_REQUIREMENTS,
        metadata_bytes: MAX_METADATA_BYTES,
    };
    let kind = IndexBuildKind::ScalarI64;
    let frozen = freeze_index_candidate(original, [0x41; 32], &ordered, &grant, kind).await.unwrap();
    assert_eq!(frozen.version, original.version + 1);
    let transaction = lance_table::transaction::Transaction::try_from(
        pb::Transaction::decode(frozen.transaction_bytes.as_slice()).unwrap()).unwrap();
    assert!(matches!(transaction.operation, Operation::CreateIndex { new_indices, removed_indices }
        if removed_indices.is_empty() && new_indices.len() == 2
            && new_indices.iter().zip(&ordered).all(|(actual, expected)|
                pb::IndexMetadata::from(actual) == pb::IndexMetadata::from(expected))));

    assert!(require_frozen_index_roster(original, &ordered[..1], &grant, kind).is_err());
    let mut wrong_order = ordered.clone();
    wrong_order.reverse();
    assert!(require_frozen_index_roster(original, &wrong_order, &grant, kind).is_err());
    let mut overlap = ordered.clone();
    overlap[1].fragment_bitmap = overlap[0].fragment_bitmap.clone();
    assert!(require_frozen_index_roster(original, &overlap, &grant, kind).is_err());
}

/// Independently reopen the actual candidate and its original accepted base.
/// The provider-version receipts belong to the existing durable owner; this
/// method returns evidence only and never writes or adopts a source revision.
pub(crate) async fn observe_scalar_candidate(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, transaction: &ExactObject,
    transaction_sha256: [u8; 32], grant: &ScalarBuildGrant, second: Option<Uuid>,
) -> Result<u64> {
    observe_index_candidate(original, candidate, transaction, transaction_sha256,
        grant, IndexBuildKind::ScalarI64, second).await
}

pub(crate) async fn observe_official_search_candidate(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, transaction: &ExactObject,
    transaction_sha256: [u8; 32], grant: &IndexBuildGrant, kind: OfficialSearchKind,
) -> Result<u64> {
    observe_index_candidate(original, candidate, transaction, transaction_sha256,
        grant, IndexBuildKind::Search(kind), None).await
}

async fn observe_index_candidate(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, transaction: &ExactObject,
    transaction_sha256: [u8; 32], grant: &IndexBuildGrant, kind: IndexBuildKind, second: Option<Uuid>,
) -> Result<u64> {
    use lance_table::transaction::Transaction;
    let fragments = original.require_index_build(grant, kind).await?;
    if second.is_some_and(|id| id.is_nil() || id == grant.index_uuid || id == grant.transaction_uuid
        || !matches!(kind, IndexBuildKind::ScalarI64) || fragments.len() != 2)
    {
        return Err(invalid("Observed two-scalar cohort differs from its original distinct grant"));
    }
    let base = &original.manifest;
    let manifest = &candidate.manifest;
    let expected_version = base.version.checked_add(1)
        .ok_or_else(|| invalid("Scalar observation version overflow"))?;
    let transaction_uuid = grant.transaction_uuid.hyphenated().to_string();
    let transaction_file = format!("{}-{transaction_uuid}.txn", base.version);
    if manifest.version != expected_version || manifest.tag.as_ref() != Some(&grant.intent)
        || manifest.transaction_file.as_ref() != Some(&transaction_file)
        || manifest.timestamp_nanos != grant.timestamp_nanos
        || manifest.schema.fields != base.schema.fields || manifest.schema.metadata != base.schema.metadata
        || manifest.fragments != base.fragments || manifest.next_row_id != base.next_row_id
        || manifest.max_fragment_id != base.max_fragment_id || manifest.max_allocated_field_id != base.max_allocated_field_id
        || manifest.reader_feature_flags != base.reader_feature_flags
        || manifest.branch != base.branch || manifest.base_paths != base.base_paths
        || manifest.config != base.config || manifest.table_metadata != base.table_metadata
        || manifest.data_storage_format != base.data_storage_format
        || manifest.clustering != base.clustering || manifest.max_clustering_id != base.max_clustering_id
        || !manifest.uses_stable_row_ids() || candidate.manifest_object.size()
            .checked_add(transaction.size()).is_none_or(|bytes| bytes > grant.metadata_bytes)
    {
        return Err(invalid("Observed scalar candidate does not preserve its original exact accepted base"));
    }
    let page = candidate.index_inventory_page(candidate.manifest_sha256, 0, 2).await?;
    let mut expected = [Some(grant.index_uuid), second].into_iter().flatten().collect::<Vec<_>>();
    expected.sort_unstable();
    if page.total_segments != expected.len() || page.next_offset.is_some()
        || !page.segments.iter().map(|index| index.uuid).eq(expected.iter().copied())
    {
        return Err(invalid("Observed candidate differs from its original exact index roster"));
    }
    let index = &page.segments[0];
    require_frozen_index_roster(base, page.segments, grant, kind)?;
    if second.is_some() {
        for (segment, fragment) in page.segments.iter().zip(&fragments) {
            if segment.fragment_bitmap.as_ref().is_none_or(|coverage|
                coverage.len() != 1 || !coverage.contains(*fragment))
            {
                return Err(invalid("Observed scalar contributor differs from its assigned original fragment"));
            }
        }
    }
    if manifest.writer_feature_flags != expected_writer_flags(base, index) {
        return Err(invalid("Observed official candidate writer flags differ from the actual index row domain"));
    }
    let mut hash = Sha256::new();
    let mut bytes = Vec::new();
    let mut chunks = transaction.stream_range(0..transaction.size(), IO_CHUNK).await?;
    while let Some(chunk) = chunks.try_next().await? {
        if bytes.len().checked_add(chunk.len()).is_none_or(|size| size as u64 > transaction.size()) {
            return Err(invalid("Observed scalar transaction exceeds its original receipt"));
        }
        hash.update(&chunk);
        bytes.extend_from_slice(&chunk);
    }
    if bytes.len() as u64 != transaction.size() || <[u8; 32]>::from(hash.finalize()) != transaction_sha256 {
        return Err(invalid("Observed scalar transaction content differs from its exact receipt"));
    }
    let transaction = Transaction::try_from(pb::Transaction::decode(bytes.as_slice())
        .map_err(|error| invalid(error.to_string()))?)?;
    if transaction.read_version != base.version || transaction.uuid != transaction_uuid
        || transaction.tag.as_ref() != Some(&grant.intent)
        || !matches!(&transaction.operation, Operation::CreateIndex { new_indices, removed_indices }
            if new_indices.as_slice() == page.segments && removed_indices.is_empty()) {
        return Err(invalid("Observed scalar transaction differs from its exact original segment"));
    }
    let paths = match kind {
        IndexBuildKind::ScalarI64 if second.is_some() => candidate.plan_scalar_contributors(
            candidate.manifest_sha256, grant.field, 2).await?,
        IndexBuildKind::ScalarI64 => candidate.plan_indexed_i64(candidate.manifest_sha256, grant.field).await?,
        IndexBuildKind::Search(search) => candidate.plan_official_search(candidate.manifest_sha256, grant.field, search).await?,
    };
    let same_plan = if second.is_some() {
        paths.scalar_contributor_uuids().eq(expected.iter().map(Uuid::as_bytes))
    } else {
        paths.segment_uuid == grant.index_uuid
    };
    if !same_plan || paths.rows != grant.rows || paths.objects.len() != candidate.objects.receipts.len() {
        return Err(invalid("Scalar candidate closure differs from the complete exact manifest dependencies"));
    }
    for required in &paths.objects {
        let receipt = candidate.objects.require(required.base, &required.path)?;
        if required.expected_bytes.is_some_and(|size| size != receipt.size()) {
            return Err(invalid("Observed scalar dependency differs from its immutable member"));
        }
    }
    match kind {
        IndexBuildKind::ScalarI64 if second.is_some() => candidate.observe_scalar_i64_roster(
            candidate.manifest_sha256, grant.field, &expected).await,
        IndexBuildKind::ScalarI64 => candidate.observe_scalar_i64_coverage(
            candidate.manifest_sha256, grant.field, grant.index_uuid).await,
        IndexBuildKind::Search(search) => candidate.observe_official_search_coverage(
            candidate.manifest_sha256, grant.field, grant.index_uuid, search).await,
    }
}
