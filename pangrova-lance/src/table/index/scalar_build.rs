//! Private official full stable-index producer for BTree and explicitly
//! typed single-segment vector/full-text operations. An already admitted retained source
//! owns all reads; an independent bounded local SDK stage owns only its
//! allocated INDEX namespace. No provider write or catalog publication here.
use super::*;
use super::index_query::OfficialSearchKind;
use async_trait::async_trait;
use futures::{stream, StreamExt};
use lance::{
    dataset::builder::DatasetBuilder, index::{DatasetIndexExt, vector::VectorIndexParams}, session::Session, Dataset,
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
    read::managed::CatalogReadResolver,
    write::snapshot_change::FrozenSnapshotCandidate,
    write::private_generated_stage::{GeneratedStageStore, SdkScalarSegmentNamespace},
};

pub(super) const MAX_INDEX_BYTES: u64 = 64 * 1024 * 1024;
const MAX_METADATA_BYTES: u64 = 8 * 1024 * 1024;
pub(super) const IO_CHUNK: usize = 64 * 1024;

#[derive(Clone)]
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
    pub(crate) sdk_segments: Vec<(u32, Uuid)>,
    owners: Vec<(Arc<GeneratedStageStore>, usize)>,
}
pub(crate) type ScalarIndexStage = OfficialIndexStage;

impl OfficialIndexStage {
    pub(crate) fn outputs(&self) -> &[OfficialIndexOutput] { &self.outputs }

    // Private spill ownership ends only after original transfers join.
    // This cannot acknowledge any destination or publish a version.
    pub(crate) fn retire(&mut self) -> Result<()> {
        if self.owners.iter().any(|(owner, members)| Arc::strong_count(owner) != *members + 1) {
            return Err(invalid("Scalar stage transfers have not joined"));
        }
        for (owner, _) in &self.owners {
            owner.retire().map_err(invalid)?;
        }
        self.outputs.clear();
        self.owners.clear();
        Ok(())
    }
}

fn denied(message: &'static str) -> object_store::Error {
    object_store::Error::Generic {
        store: "private official index",
        source: std::io::Error::other(message).into(),
    }
}

#[derive(Clone, Debug)]
enum IndexOutputScope {
    Reserved(Arc<[Path]>),
    SdkSegment { table_root: Path, namespace: Arc<SdkScalarSegmentNamespace> },
}

impl IndexOutputScope {
    fn contains(&self, path: &Path) -> bool {
        match self {
            Self::Reserved(roots) => roots.iter().any(|root| path.prefix_matches(root)),
            Self::SdkSegment { table_root, namespace } => path.as_ref().strip_prefix(table_root.as_ref())
                .and_then(|relative| relative.strip_prefix('/'))
                .is_some_and(|relative| namespace.allows_scope(relative)),
        }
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
    scope: IndexOutputScope,
    output: Arc<GeneratedStageStore>,
}
impl std::fmt::Display for IndexBuildStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PrivateOfficialIndexBuildStore")
    }
}
impl IndexBuildStore {
    fn in_index_scope(&self, path: &Path) -> bool {
        self.scope.contains(path)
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
        let scope = self.scope.clone();
        self.output.list(Some(&local)).map(move |entry| {
            let mut item = entry?;
            let relative = item.location.as_ref().strip_prefix(local_root.as_ref())
                .and_then(|value| value.strip_prefix('/'))
                .ok_or_else(|| denied("Scalar stage listed an unrelated object"))?;
            item.location = Path::from_iter(base.parts().chain(Path::parse(relative)?.parts()));
            if !scope.contains(&item.location) {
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

/// A newly generated SDK segment owns exactly its declared private members.
pub(super) fn seal_exact_sdk_btree_members(output: &GeneratedStageStore, id: Uuid,
    files: Option<&[lance_table::format::IndexFile]>,
) -> Result<BTreeMap<Path, u64>> {
    let files = files.filter(|files| !files.is_empty())
        .ok_or_else(|| invalid("SDK BTree contributor has no members"))?;
    let sealed = output.seal_sdk_scalar_segment(id)?;
    let prefix = format!("_indices/{}/", id.hyphenated());
    let mut expected = BTreeMap::new();
    for member in files {
        if member.size_bytes == 0
            || expected.insert(format!("{prefix}{}", member.path), member.size_bytes).is_some()
        {
            return Err(invalid("SDK BTree contributor declared a member twice"));
        }
    }
    let staged = sealed.iter().map(|(path, length)| output.relative(path).map(|relative| (relative, *length)))
        .collect::<object_store::Result<BTreeMap<_, _>>>()?;
    if staged != expected {
        return Err(invalid("SDK BTree contributor differs from its exact closed members"));
    }
    Ok(sealed)
}

fn valid_identifier(value: &str) -> bool {
    !value.is_empty() && value.len() <= 8192 &&
        value.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

impl SnapshotReadSession {
    async fn require_index_build(
        &self, grant: &IndexBuildGrant, kind: IndexBuildKind,
    ) -> Result<(Vec<u32>, Option<&IndexMetadata>)> {
        use index_query::{MAX_QUERY_FRAGMENTS, MAX_QUERY_ROWS, STABLE_IDENTITY_ROW_BYTES};
        let retained = match kind {
            IndexBuildKind::Search(search) if self.manifest.index_section.is_some() =>
                Some(self.require_retained_official_create_source(grant.field, &grant.index_name, search).await?),
            _ => {
                self.require_complete_mutation_scope()?;
                None
            }
        };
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
        Ok((fragments, retained))
    }

    /// One independently admitted prior official search index, not a general mutation scope.
    pub(super) async fn require_retained_official_create_source(
        &self, new_field: i32, new_name: &str, new_kind: OfficialSearchKind,
    ) -> Result<&IndexMetadata> {
        let page = self.index_inventory_page(self.manifest_sha256, 0, 2).await?;
        let [prior] = page.segments else {
            return Err(invalid("Official CREATE requires one independently retained prior contributor"));
        };
        let [field] = prior.fields.as_slice() else {
            return Err(invalid("Retained official index has no exact top-level field"));
        };
        if page.next_offset.is_some() || prior.uuid.is_nil() || prior.name == new_name || *field == new_field
            || !prior.covering_fields.is_empty() || prior.results_are_row_addrs()
            || !self.manifest_inline_visibility
        {
            return Err(invalid("Official CREATE cannot alias the original stable-row contributor"));
        }
        let prior_kind = match new_kind {
            OfficialSearchKind::IvfFlatL2 { .. } => OfficialSearchKind::Utf8Bm25SimpleEnglishV15,
            OfficialSearchKind::Utf8Bm25SimpleEnglishV15 => {
                let name = &self.manifest.schema.fields.iter().find(|candidate| candidate.id == *field)
                    .ok_or_else(|| invalid("Retained IVF_FLAT field is missing"))?.name;
                let schema = self.schema();
                let arrow_schema::DataType::FixedSizeList(_, dimensions) = schema.field_with_name(name)?.data_type()
                else { return Err(invalid("Retained IVF_FLAT field has no fixed vector width")); };
                OfficialSearchKind::IvfFlatL2 { dimensions: *dimensions }
            }
        };
        // Reuse the strict manifest/coverage/field checks of the existing
        // exact query lane. No directory listing or SDK latest lookup.
        let plan = self.plan_official_search(self.manifest_sha256, *field, prior_kind).await?;
        if plan.segment_uuid != prior.uuid || plan.objects.len() != self.objects.receipts.len() {
            return Err(invalid("Official CREATE prior index differs from its complete exact source receipts"));
        }
        for required in &plan.objects {
            let receipt = self.objects.require(required.base, &required.path)?;
            if receipt.location() != &required.path
                || required.expected_bytes.is_some_and(|size| size != receipt.size()) {
                return Err(invalid("Official CREATE prior member differs from its immutable receipt"));
            }
            receipt.verify().await?;
        }
        Ok(prior)
    }

    /// Official SDK only prepares a segment. No high-level committed create
    /// index or latest resolution is permitted. The original V320 owner
    /// receives actual immutable member facts and later performs publication.
    pub(crate) async fn prepare_scalar_index(&self, grant: &ScalarBuildGrant, spill: &FsPath,
        second: Option<Uuid>) -> Result<ScalarIndexStage> {
        if second.is_some() {
            return Err(invalid("Pinned Lance BTree fragments require SDK-assigned physical IDs"));
        }
        self.prepare_index(grant, IndexBuildKind::ScalarI64, spill).await
    }

    pub(crate) async fn prepare_official_search_index(
        &self, grant: &IndexBuildGrant, kind: OfficialSearchKind, spill: &FsPath,
    ) -> Result<OfficialIndexStage> {
        self.prepare_index(grant, IndexBuildKind::Search(kind), spill).await
    }

    /// Build one SDK-generated physical BTree contributor against the original
    /// sealed source. This isolated stage does not upload, merge, or publish.
    pub(crate) async fn prepare_sdk_btree_fragment(&self, grant: &IndexBuildGrant, spill: &FsPath,
        fragment: u32) -> Result<(IndexMetadata, Arc<GeneratedStageStore>)> {
        let kind = IndexBuildKind::ScalarI64;
        let (fragments, _) = self.require_index_build(grant, kind).await?;
        if !fragments.contains(&fragment) {
            return Err(invalid("BTree fragment lies outside the original snapshot"));
        }
        let (mut dataset, source, output) =
            self.open_private_sdk_btree_stage(spill, grant.output_bytes, grant.output_objects).await?;
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
        let actual = dataset.create_index_builder(&[grant.field_name.as_str()], IndexType::BTree, &params)
            .name(grant.index_name.clone()).fragments(vec![fragment]).execute_uncommitted().await?;
        drop(dataset);
        require_index_metadata(&actual, grant, self.manifest.version, kind)?;
        if actual.uuid.is_nil() || actual.uuid == grant.index_uuid || actual.uuid == grant.transaction_uuid
            || actual.fragment_bitmap.as_ref().is_none_or(|ids| ids.len() != 1 || !ids.contains(fragment))
        {
            return Err(invalid("SDK BTree contributor differs from the exact admitted fragment"));
        }
        let original = self.manifest.fragments.iter().find(|item| u32::try_from(item.id).ok() == Some(fragment))
            .ok_or_else(|| invalid("BTree fragment is not in the original manifest"))?;
        let mut consumed = false;
        for file in original.files.iter().filter(|file| file.fields.contains(&grant.field)) {
            consumed |= source.read_selected_bytes(self.objects.file(&self.manifest, file)?.location())?;
        }
        if !consumed || Arc::strong_count(&output) != 1 {
            return Err(invalid("SDK BTree contributor did not join its original carrier and output owner"));
        }
        seal_exact_sdk_btree_members(&output, actual.uuid, actual.files.as_deref())?;
        Ok((actual, output))
    }

    /// One official operation reads the frozen source inventory and writes
    /// only a single newly elected SDK index namespace in private spill.
    pub(super) async fn open_private_sdk_btree_stage(&self, spill: &FsPath, output_bytes: u64, output_objects: usize,
    ) -> Result<(Dataset, Arc<ExactReadOnlyStore>, Arc<GeneratedStageStore>)> {
        self.manifest_object.verify().await?;
        let mut inputs = self.objects.receipts.values()
            .map(|object| (object.location().clone(), object.clone())).collect::<HashMap<_, _>>();
        inputs.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        self.open_sdk_index_overlay(self.manifest.clone(), inputs, spill, output_bytes, output_objects).await
    }

    /// A private rewrite scans only the settled DATA objects of its new physical row domain.
    /// No opening by table URI, discovery, or write outside the existing SDK index stage.
    pub(super) async fn open_sdk_index_overlay(
        &self, projection: Manifest, inputs: HashMap<Path, ExactObject>, spill: &FsPath,
        output_bytes: u64, output_objects: usize,
    ) -> Result<(Dataset, Arc<ExactReadOnlyStore>, Arc<GeneratedStageStore>)> {
        let selected = inputs.keys().cloned().collect();
        let source = Arc::new(ExactReadOnlyStore::with_inventory(inputs, self.metadata_budget)?);
        let base = self.objects.root(None)?.clone();
        let output = GeneratedStageStore::new_sdk_scalar_segment(spill, output_bytes, output_objects)
            .map_err(invalid)?;
        let overlay = Arc::new(IndexBuildStore {
            source: source.clone(), selected, base: base.clone(), output: output.clone(),
            scope: IndexOutputScope::SdkSegment { table_root: base.clone(), namespace: output.sdk_scalar_namespace() },
        });
        let resolver = Arc::new(CatalogReadResolver::new(base.clone(), ManifestLocation {
            version: self.manifest.version, path: self.manifest_object.location().clone(),
            size: Some(self.manifest_object.size()), naming_scheme: ManifestNamingScheme::V1,
            e_tag: None, identity: Some(self.membership.id().to_owned()), last_modified: None,
        }));
        let dataset = DatasetBuilder::load_by_uri(
            Arc::new(Session::new(0, self.metadata_budget as usize, Default::default())),
            Some(projection), Some(FileReaderOptions::default()),
            "pangrova-exact://selected/".to_owned(), Some(self.manifest.version),
            Arc::new(crate::storage::sdk::scoped_lance_store(overlay)), base, resolver, None, None,
        ).await?;
        if dataset.version_id() != self.manifest.version || dataset.manifest().tag != self.manifest.tag {
            return Err(invalid("SDK BTree stage differs from its original accepted snapshot"));
        }
        source.allow_data_reads();
        Ok((dataset, source, output))
    }

    /// Prepare one atomic candidate from the complete generated BTree roster.
    /// Each SDK invocation owns a disjoint fragment under one admitted aggregate budget.
    pub(crate) async fn prepare_sdk_scalar_index(&self, grant: &IndexBuildGrant, spill: &FsPath,
        admitted: &[(u32, u64)]) -> Result<ScalarIndexStage> {
        self.prepare_sdk_scalar_candidate(grant, spill, admitted, None).await
    }

    pub(crate) async fn prepare_sdk_scalar_candidate(&self, grant: &IndexBuildGrant, spill: &FsPath,
        admitted: &[(u32, u64)], residual: Option<(u32, u64)>) -> Result<ScalarIndexStage> {
        self.require_index_build(grant, IndexBuildKind::ScalarI64).await?;
        require_sdk_fragment_scope(&self.manifest, admitted, residual, grant)?;
        let indexed_rows = admitted.iter().map(|(_, count)| count).sum::<u64>();
        let mut remaining = grant.clone();
        let mut sdk_segments = Vec::with_capacity(admitted.len());
        let mut segments = Vec::with_capacity(admitted.len());
        let mut owners = Vec::with_capacity(admitted.len());
        let mut outputs = Vec::new();
        for &(fragment, _) in admitted {
            let (actual, output) = self.prepare_sdk_btree_fragment(&remaining, spill, fragment).await?;
            let inventory = output.seal_sdk_scalar_segment(actual.uuid)?;
            let count = inventory.len();
            if outputs.len().checked_add(count).and_then(|total| total.checked_add(self.objects.receipts.len()))
                .is_none_or(|total| total >= MAX_PARTITION_REQUIREMENTS)
            {
                return Err(invalid("SDK BTree roster exceeds its original joined object limit"));
            }
            remaining.output_objects = remaining.output_objects.checked_sub(count)
                .ok_or_else(|| invalid("SDK BTree roster exceeds its admitted output count"))?;
            for (path, size) in inventory {
                remaining.output_bytes = remaining.output_bytes.checked_sub(size)
                    .ok_or_else(|| invalid("SDK BTree roster exceeds its admitted output bytes"))?;
                outputs.push(closed_index_output(&output, &path, size).await?);
            }
            sdk_segments.push((fragment, actual.uuid));
            segments.push(actual);
            owners.push((output, count));
        }
        segments.sort_unstable_by_key(|segment| segment.uuid);
        outputs.sort_unstable_by(|left, right| left.relative.cmp(&right.relative));
        let index = segments.first().cloned()
            .ok_or_else(|| invalid("SDK BTree candidate lacks its original segment roster"))?;
        let frozen = freeze_index_candidate(&self.manifest, self.manifest_sha256, &segments, grant,
            IndexBuildKind::ScalarI64, Some(&sdk_segments), residual.map(|(id, _)| id), &[]).await?;
        Ok(OfficialIndexStage { frozen, index, rows: indexed_rows, outputs, sdk_segments, owners })
    }

    async fn prepare_index(&self, grant: &IndexBuildGrant, kind: IndexBuildKind, spill: &FsPath)
        -> Result<OfficialIndexStage> {
        let (fragments, retained) = self.require_index_build(grant, kind).await?;
        self.manifest_object.verify().await?;
        let mut sources = self.objects.receipts.values()
            .map(|object| (object.location().clone(), object.clone())).collect::<HashMap<_, _>>();
        sources.insert(self.manifest_object.location().clone(), self.manifest_object.clone());
        let selected = sources.keys().cloned().collect();
        let source = Arc::new(ExactReadOnlyStore::with_inventory(sources, self.metadata_budget)?);
        let base = self.objects.root(None)?.clone();
        let roster = [grant.index_uuid];
        let output = match kind {
            IndexBuildKind::ScalarI64 => GeneratedStageStore::new_scalar_index(
                spill, grant.output_bytes, grant.output_objects, &roster),
            IndexBuildKind::Search(OfficialSearchKind::IvfFlatL2 { .. }) =>
                GeneratedStageStore::new_ivf_flat_index(spill, grant.output_bytes, grant.output_objects,
                    grant.index_uuid),
            IndexBuildKind::Search(OfficialSearchKind::Utf8Bm25SimpleEnglishV15) =>
                GeneratedStageStore::new_inverted_index(spill, grant.output_bytes, grant.output_objects,
                    grant.index_uuid),
        }.map_err(invalid)?;
        let index_roots = roster.iter().map(|id| base.clone().join("_indices").join(id.to_string()))
            .collect::<Vec<_>>().into();
        let owner = Arc::new(IndexBuildStore {
            source: source.clone(), selected, base: base.clone(),
            scope: IndexOutputScope::Reserved(index_roots), output: output.clone(),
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
            Arc::new(crate::storage::sdk::scoped_lance_store(owner)), base, resolver, None, None,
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
        let index = match kind {
            IndexBuildKind::ScalarI64 => {
                let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
                dataset.create_index_builder(&[grant.field_name.as_str()], IndexType::BTree, &params)
                    .name(grant.index_name.clone()).index_uuid(grant.index_uuid).execute_uncommitted().await?
            }
            IndexBuildKind::Search(search) => build_uncommitted_ranked_index(
                &mut dataset, &grant.field_name, &grant.index_name, grant.index_uuid, search,
                self.decoded_budget).await?,
        };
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
        require_index(&index, grant, self.manifest.version, &fragments, kind)?;
        let segments = [index.clone()];
        if Arc::strong_count(&output) != 1 {
            return Err(invalid("Scalar SDK output owner did not join"));
        }
        let inventory = match kind {
            IndexBuildKind::ScalarI64 => output.seal_scalar_index(&roster)?,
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
        let count = inventory.len();
        let mut outputs = Vec::with_capacity(count);
        for (path, size) in inventory {
            outputs.push(closed_index_output(&output, &path, size).await?);
        }
        let retained = retained.cloned().into_iter().collect::<Vec<_>>();
        let frozen = freeze_index_candidate(&self.manifest, self.manifest_sha256, &segments, grant, kind,
            None, None, &retained)
            .await?;
        Ok(OfficialIndexStage { frozen, index, rows: grant.rows, outputs, sdk_segments: Vec::new(),
            owners: vec![(output, count)] })
    }
}

pub(super) async fn closed_index_output(owner: &Arc<GeneratedStageStore>, path: &Path, size: u64)
    -> Result<OfficialIndexOutput> {
    let metadata = crate::table::control_metadata::observe(owner.as_ref(), path, None).await?;
    if metadata.size != size {
        return Err(invalid("Closed scalar output differs from its original stage size"));
    }
    let exact = ExactObject::new(owner.clone(), metadata, IO_CHUNK)?;
    let mut seen = 0u64;
    let mut hash = Sha256::new();
    let mut chunks = exact.stream_range(0..size, IO_CHUNK).await?;
    while let Some(chunk) = chunks.try_next().await? {
        seen = seen.checked_add(chunk.len() as u64).ok_or_else(|| invalid("Scalar output size overflow"))?;
        hash.update(chunk);
    }
    if seen != size { return Err(invalid("Closed scalar output is incomplete")); }
    Ok(OfficialIndexOutput { relative: owner.relative(path)?, sha256: hash.finalize().into(), object: exact })
}

fn require_sdk_fragment_scope(original: &Manifest, admitted: &[(u32, u64)], residual: Option<(u32, u64)>,
    grant: &IndexBuildGrant) -> Result<()> {
    let all_fragments = admitted.len() + residual.is_some() as usize;
    if admitted.len() < 2 || all_fragments > index_query::MAX_QUERY_FRAGMENTS
        || all_fragments != original.fragments.len() || admitted.len() > grant.output_objects
        || (residual.is_some() && admitted.len() != 2)
        || admitted.windows(2).any(|pair| pair[0].0 >= pair[1].0)
        || residual.is_some_and(|(id, rows)| rows == 0 || admitted.iter().any(|(covered, _)| *covered == id))
    {
        return Err(invalid("SDK BTree request lacks its complete bounded fragment scope"));
    }
    let mut actual = original.fragments.iter().map(|fragment| {
        let id = u32::try_from(fragment.id).map_err(|_| invalid("Original fragment ID exceeds official BTree coverage"))?;
        let rows = fragment.physical_rows.filter(|rows| *rows > 0)
            .ok_or_else(|| invalid("Original BTree fragment lacks its exact row count"))?;
        Ok((id, rows as u64))
    }).collect::<Result<Vec<_>>>()?;
    actual.sort_unstable();
    let mut claimed = admitted.to_vec();
    claimed.extend(residual);
    claimed.sort_unstable();
    if actual != claimed || actual.iter().try_fold(0u64, |total, (_, rows)| total.checked_add(*rows)) != Some(grant.rows) {
        return Err(invalid("SDK BTree request differs from the actual immutable original fragment scope"));
    }
    Ok(())
}

/// Build one rankable index on an already admitted SDK dataset without committing it.
pub(super) async fn build_uncommitted_ranked_index(
    dataset: &mut Dataset, field_name: &str, index_name: &str, index_uuid: Uuid,
    search: OfficialSearchKind, decoded_budget: usize,
) -> Result<IndexMetadata> {
    let index = match search {
        OfficialSearchKind::IvfFlatL2 { .. } => {
            let metric = "l2".try_into()
                .map_err(|error| invalid(format!("Official L2 metric unavailable: {error}")))?;
            let params = VectorIndexParams::ivf_flat(1, metric);
            dataset.create_index_builder(&[field_name], IndexType::Vector, &params)
                .name(index_name.to_owned()).index_uuid(index_uuid).execute_uncommitted().await?
        }
        OfficialSearchKind::Utf8Bm25SimpleEnglishV15 => {
            let memory_limit_mb = (decoded_budget / 4 / (1024 * 1024)) as u64;
            if memory_limit_mb == 0 {
                return Err(invalid("Official BM25 build lacks its original decoded memory grant"));
            }
            let params = OfficialSearchKind::bm25_params().num_workers(1).memory_limit_mb(memory_limit_mb);
            dataset.create_index_builder(&[field_name], IndexType::Inverted, &params)
                .name(index_name.to_owned()).index_uuid(index_uuid).execute_uncommitted().await?
        }
    };
    Ok(index)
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
// publications. Only the bounded B-tree cohort can carry multiple contributors;
// the union must be exactly the original physical scope, with no overlap.
fn require_frozen_index_roster(original: &Manifest, segments: &[IndexMetadata],
    grant: &IndexBuildGrant, kind: IndexBuildKind, sdk_segments: Option<&[(u32, Uuid)]>,
    residual_fragment: Option<u32>) -> Result<()> {
    if segments.is_empty() || segments.len() > index_query::MAX_QUERY_FRAGMENTS
        || segments.len() > grant.output_objects
        || (segments.len() > 1 && !matches!(kind, IndexBuildKind::ScalarI64))
        || sdk_segments.is_none() && !segments.iter().any(|segment| segment.uuid == grant.index_uuid)
        || segments.windows(2).any(|pair| pair[0].uuid >= pair[1].uuid)
        || residual_fragment.is_some() && (sdk_segments.is_none() || segments.len() != 2)
    {
        return Err(invalid("Official candidate index roster differs from its admitted cohort"));
    }
    let physical = sdk_segments.map(|assigned| assigned.iter().map(|(fragment, uuid)| (*uuid, *fragment))
        .collect::<HashMap<_, _>>());
    if physical.as_ref().is_some_and(|ids| ids.len() != segments.len()
        || ids.len() != sdk_segments.unwrap_or_default().len() || ids.contains_key(&grant.index_uuid)
        || ids.len() < 2 || !matches!(kind, IndexBuildKind::ScalarI64))
    {
        return Err(invalid("SDK BTree candidate differs from its exact captured physical roster"));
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
        if let Some(ids) = &physical {
            let fragment = ids.get(&segment.uuid).ok_or_else(|| invalid("Unexpected SDK BTree physical segment"))?;
            if coverage.len() != 1 || !coverage.contains(*fragment) {
                return Err(invalid("SDK BTree segment differs from its exact assigned fragment"));
            }
        }
        for fragment in coverage.iter() {
            if !remaining.remove(&fragment) {
                return Err(invalid("Official candidate index coverage overlaps or names a foreign fragment"));
            }
        }
    }
    if residual_fragment.is_some_and(|fragment| !remaining.remove(&fragment)) || !remaining.is_empty() {
        return Err(invalid("Official candidate index coverage differs from its admitted residual"));
    }
    Ok(())
}

async fn freeze_index_candidate(original: &Manifest, original_sha256: [u8; 32], segments: &[IndexMetadata],
    grant: &IndexBuildGrant, kind: IndexBuildKind, sdk_segments: Option<&[(u32, Uuid)]>,
    residual_fragment: Option<u32>, retained: &[IndexMetadata]) -> Result<FrozenSnapshotCandidate> {
    require_frozen_index_roster(original, segments, grant, kind, sdk_segments, residual_fragment)?;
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
    let (candidate, indices) = transaction.build_manifest(Some(original), retained.to_vec(), &transaction_file, &config)?;
    let same_roster = match kind {
        IndexBuildKind::Search(search) => split_official_create_roster(retained, &indices, grant.index_uuid, search)?
            == &segments[0],
        IndexBuildKind::ScalarI64 => retained.is_empty() && indices.as_slice() == segments,
    };
    if !same_roster || candidate.version != next_version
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
    freeze_prepared_indexed_snapshot(crate::write::snapshot_change::PreparedSnapshotChange {
        source_manifest_sha256: original_sha256, transaction, transaction_bytes, manifest: candidate,
        #[cfg(feature = "qualification")]
        files: Vec::new(),
    }, indices, grant.metadata_bytes).await
}

pub(super) async fn freeze_prepared_indexed_snapshot(
    prepared: crate::write::snapshot_change::PreparedSnapshotChange, indices: Vec<IndexMetadata>, metadata_budget: u64,
) -> Result<FrozenSnapshotCandidate> {
    let crate::write::snapshot_change::PreparedSnapshotChange {
        source_manifest_sha256: original_sha256, transaction, transaction_bytes, manifest: mut candidate, ..
    } = prepared;
    let next_version = candidate.version;
    let transaction_uuid = transaction.uuid.clone();
    let intent = candidate.tag.clone().ok_or_else(|| invalid("Indexed candidate lacks its immutable intent"))?;
    let transaction_file = candidate.transaction_file.clone()
        .ok_or_else(|| invalid("Indexed candidate lacks its original transaction file"))?;
    if indices.is_empty() || transaction_bytes.is_empty() {
        return Err(invalid("Indexed candidate lacks sealed transaction or index metadata"));
    }
    let remaining = metadata_budget.checked_sub(transaction_bytes.len() as u64)
        .filter(|bytes| *bytes > 0).ok_or_else(|| invalid("Indexed candidate metadata exceeds its original grant"))?;
    let path = Path::from("indexed-candidate.manifest");
    let store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(path.clone(), remaining));
    let sdk = crate::storage::sdk::scoped_lance_store(store.clone());
    let written = write_manifest_file_to_path(&sdk, &mut candidate, Some(indices.clone()), &path,
        Some(lance_table::format::Transaction::try_from(&transaction)?)).await?;
    let size = store.head(&path).await?.size;
    if size == 0 || size > remaining || size != written.size as u64 {
        return Err(invalid("Official scalar metadata differs from its closed extent"));
    }
    let reopened = read_manifest(&sdk, &path, Some(size)).await?;
    let location = ManifestLocation {
        version: next_version, path: path.clone(), size: Some(size), naming_scheme: ManifestNamingScheme::V1,
        e_tag: None, identity: Some(intent.clone()), last_modified: None,
    };
    let reopened_indices = read_manifest_indexes(&sdk, &location, &reopened).await?;
    // Lance persists index creation time at millisecond resolution.
    // Compare all persisted fields using the SDK's protobuf representation.
    let same_roster = reopened_indices.len() == indices.len() && reopened_indices.iter().zip(&indices)
        .all(|(actual, expected)| pb::IndexMetadata::from(actual) == pb::IndexMetadata::from(expected));
    if !same_roster || reopened.version != candidate.version
        || reopened.tag != candidate.tag || reopened.transaction_file != candidate.transaction_file
        || reopened.index_section != candidate.index_section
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
        version: next_version, publication_intent_id: intent,
        transaction_uuid, transaction_file, transaction_bytes, manifest_bytes: bytes.to_vec(),
    })
}

#[cfg(test)]
async fn reopen_sdk_fixture_candidate(source: &SnapshotReadSession, candidate: &OfficialIndexStage, grant: &IndexBuildGrant)
    -> (Arc<SnapshotReadSession>, ExactObject) {
    let storage: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
    let root = source.objects.root(None).unwrap().clone();
    let mut receipts = source.objects.receipts.clone();
    for file in candidate.outputs() {
        let mut stream = file.chunks().await.unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = stream.try_next().await.unwrap() { bytes.extend_from_slice(&chunk); }
        assert_eq!(bytes.len() as u64, file.size());
        assert_eq!(<[u8; 32]>::from(Sha256::digest(&bytes)), file.sha256);
        let path = Path::from_iter(root.parts().chain(Path::parse(&file.relative).unwrap().parts()));
        storage.put(&path, bytes.into()).await.unwrap();
        let meta = crate::table::control_metadata::observe(storage.as_ref(), &path, None).await.unwrap();
        assert!(receipts.insert((None, path), ExactObject::new(storage.clone(), meta, IO_CHUNK).unwrap()).is_none());
    }
    let transaction_path = root.clone().join("_transactions").join(candidate.frozen.transaction_file.as_str());
    storage.put(&transaction_path, candidate.frozen.transaction_bytes.clone().into()).await.unwrap();
    let transaction_meta = crate::table::control_metadata::observe(storage.as_ref(), &transaction_path, None).await.unwrap();
    let transaction = ExactObject::new(storage.clone(), transaction_meta, IO_CHUNK).unwrap();
    let manifest_path = root.clone().join("_pangrova").join("prepared").join(format!("{}.manifest", grant.intent));
    storage.put(&manifest_path, candidate.frozen.manifest_bytes.clone().into()).await.unwrap();
    let manifest_meta = crate::table::control_metadata::observe(storage.as_ref(), &manifest_path, None).await.unwrap();
    let manifest = ExactObject::new(storage, manifest_meta, IO_CHUNK).unwrap();
    let reopened = SnapshotReadSession::open(SnapshotReadInput {
        membership: ReadMembership::CatalogV1 { id: grant.intent.clone(),
            schema_sha256: legacy_digest(&source.schema()).unwrap() },
        version: candidate.frozen.version, manifest_sha256: candidate.frozen.candidate_manifest_sha256,
        manifest, dataset_root: root, bases: HashMap::new(), objects: receipts,
    }, source.row_budget, source.metadata_budget, source.decoded_budget).await.unwrap();
    (reopened, transaction)
}

#[cfg(test)]
pub(crate) async fn exercise_sdk_allocated_fragment_stages(source: &SnapshotReadSession, spill: &FsPath,
    rows: u64) {
    let mut grant = IndexBuildGrant {
        rows,
        field: source.manifest.schema.fields.iter().find(|field| field.name == "key").unwrap().id,
        field_name: "key".to_owned(),
        index_name: "key_index".to_owned(),
        index_uuid: Uuid::from_u128(1),
        transaction_uuid: Uuid::from_u128(2),
        intent: "c".repeat(64),
        timestamp_nanos: source.manifest.timestamp_nanos + 1_000_000,
        output_bytes: MAX_INDEX_BYTES,
        output_objects: MAX_PARTITION_REQUIREMENTS,
        metadata_bytes: MAX_METADATA_BYTES,
    };
    let reserved_second = Uuid::from_u128(3);
    let refused = source.prepare_scalar_index(&grant, spill, Some(reserved_second)).await.err().unwrap();
    assert!(refused.to_string().contains("SDK-assigned physical IDs"));
    let mut ids = HashSet::new();
    assert!(source.prepare_sdk_btree_fragment(&grant, spill, u32::MAX).await.is_err());
    for fragment in source.manifest.fragments.iter() {
        let selected = u32::try_from(fragment.id).unwrap();
        let (actual, output) = source.prepare_sdk_btree_fragment(&grant, spill, selected).await.unwrap();
        assert!(ids.insert(actual.uuid));
        let members = output.seal_sdk_scalar_segment(actual.uuid).unwrap();
        let written = members.values().copied().sum::<u64>();
        grant.output_bytes = grant.output_bytes.checked_sub(written).unwrap();
        grant.output_objects = grant.output_objects.checked_sub(members.len()).unwrap();
        output.retire().unwrap();
    }
    assert_eq!(ids.len(), source.manifest.fragments.len());
    let mut scope = source.manifest.fragments.iter().map(|fragment|
        (u32::try_from(fragment.id).unwrap(), fragment.physical_rows.unwrap() as u64)).collect::<Vec<_>>();
    scope.sort_unstable();
    grant.output_bytes = MAX_INDEX_BYTES;
    grant.output_objects = MAX_PARTITION_REQUIREMENTS;
    let mut candidate = source.prepare_sdk_scalar_index(&grant, spill, &scope).await.unwrap();
    assert_eq!(candidate.sdk_segments.len(), scope.len());
    assert!(candidate.sdk_segments.iter().zip(&scope).all(|((actual, sdk_id), (expected, _))|
        actual == expected && *sdk_id != grant.index_uuid && *sdk_id != grant.transaction_uuid));
    let transaction = lance_table::transaction::Transaction::try_from(
        pb::Transaction::decode(candidate.frozen.transaction_bytes.as_slice()).unwrap()).unwrap();
    assert!(matches!(transaction.operation, Operation::CreateIndex { new_indices, removed_indices }
        if removed_indices.is_empty() && new_indices.len() == scope.len()
            && new_indices.iter().all(|segment| candidate.sdk_segments.iter().any(|(_, uuid)| *uuid == segment.uuid))));
    assert!(source.prepare_sdk_scalar_index(&grant, spill, &scope[..scope.len() - 1]).await.is_err());
    if scope.len() == 3 {
        let mut partial_grant = grant.clone();
        partial_grant.intent = "e".repeat(64);
        partial_grant.transaction_uuid = Uuid::from_u128(4);
        let mut partial = source.prepare_sdk_scalar_candidate(&partial_grant, spill, &scope[..2], Some(scope[2]))
            .await.unwrap();
        assert_eq!(partial.rows, rows - scope[2].1);
        let transaction = lance_table::transaction::Transaction::try_from(
            pb::Transaction::decode(partial.frozen.transaction_bytes.as_slice()).unwrap()).unwrap();
        assert!(matches!(transaction.operation, Operation::CreateIndex { new_indices, removed_indices }
            if removed_indices.is_empty() && new_indices.len() == 2
                && new_indices.iter().all(|index| index.fragment_bitmap.as_ref().is_some_and(|fragments|
                    fragments.len() == 1 && !fragments.contains(scope[2].0)))));
        assert!(source.prepare_sdk_scalar_candidate(&grant, spill, &scope[..2], Some(scope[0])).await.is_err());
        assert!(source.prepare_sdk_scalar_candidate(&grant, spill, &scope[..2],
            Some((scope[2].0, scope[2].1 + 1))).await.is_err());
        let (reopened, transaction) = reopen_sdk_fixture_candidate(source, &partial, &partial_grant).await;
        assert_eq!(observe_sdk_scalar_candidate(source, &reopened, &transaction,
            partial.frozen.transaction_sha256, &partial_grant, &scope[..2], &partial.sdk_segments, Some(scope[2]))
            .await.unwrap(), partial.rows);
        assert!(observe_sdk_scalar_candidate(source, &reopened, &transaction,
            partial.frozen.transaction_sha256, &partial_grant, &scope[..2], &partial.sdk_segments, None)
            .await.is_err());
        partial.retire().unwrap();
    }
    let size: u64 = candidate.outputs().iter().map(|output| output.size()).sum();
    let count = candidate.outputs().len();
    grant.output_bytes = size - 1;
    assert!(source.prepare_sdk_scalar_index(&grant, spill, &scope).await.is_err());
    grant.output_bytes = MAX_INDEX_BYTES;
    grant.output_objects = count - 1;
    assert!(source.prepare_sdk_scalar_index(&grant, spill, &scope).await.is_err());
    grant.output_objects = MAX_PARTITION_REQUIREMENTS;
    let (reopened, transaction) = reopen_sdk_fixture_candidate(source, &candidate, &grant).await;
    let mut reassigned = candidate.sdk_segments.clone();
    let first = reassigned[0].1;
    reassigned[0].1 = reassigned[1].1;
    reassigned[1].1 = first;
    let exact_sha = candidate.frozen.transaction_sha256;
    assert!(observe_sdk_scalar_candidate(source, &reopened, &transaction, exact_sha,
        &grant, &scope, &reassigned, None).await.is_err());
    assert!(observe_sdk_scalar_candidate(source, &reopened, &transaction, [0; 32],
        &grant, &scope, &candidate.sdk_segments, None).await.is_err());
    assert_eq!(observe_sdk_scalar_candidate(source, &reopened, &transaction, exact_sha,
        &grant, &scope, &candidate.sdk_segments, None).await.unwrap(), rows);
    candidate.retire().unwrap();

}

#[cfg(test)]
pub(crate) async fn exercise_frozen_scalar_roster(original: &Manifest, segments: &[IndexMetadata], rows: u64) {
    let mut ordered = segments.to_vec();
    ordered.sort_unstable_by_key(|index| index.uuid);
    assert!(ordered.len() >= 2);
    let grant = IndexBuildGrant {
        rows,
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
    let frozen = freeze_index_candidate(original, [0x41; 32], &ordered, &grant, kind, None, None, &[])
        .await.unwrap();
    assert_eq!(frozen.version, original.version + 1);
    let transaction = lance_table::transaction::Transaction::try_from(
        pb::Transaction::decode(frozen.transaction_bytes.as_slice()).unwrap()).unwrap();
    assert!(matches!(transaction.operation, Operation::CreateIndex { new_indices, removed_indices }
        if removed_indices.is_empty() && new_indices.len() == ordered.len()
            && new_indices.iter().zip(&ordered).all(|(actual, expected)|
                pb::IndexMetadata::from(actual) == pb::IndexMetadata::from(expected))));

    assert!(require_frozen_index_roster(original, &ordered[..ordered.len() - 1], &grant, kind, None, None).is_err());
    let mut wrong_order = ordered.clone();
    wrong_order.reverse();
    assert!(require_frozen_index_roster(original, &wrong_order, &grant, kind, None, None).is_err());
    let mut overlap = ordered.clone();
    overlap[1].fragment_bitmap = overlap[0].fragment_bitmap.clone();
    assert!(require_frozen_index_roster(original, &overlap, &grant, kind, None, None).is_err());
}

/// Independently reopen the actual candidate and its original accepted base.
/// The provider-version receipts belong to the existing durable owner; this
/// method returns evidence only and never writes or adopts a source revision.
pub(crate) async fn observe_scalar_candidate(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, transaction: &ExactObject,
    transaction_sha256: [u8; 32], grant: &ScalarBuildGrant, second: Option<Uuid>,
) -> Result<u64> {
    observe_index_candidate(original, candidate, transaction, transaction_sha256,
        grant, IndexBuildKind::ScalarI64, second, None, None).await
}

pub(crate) async fn observe_official_search_candidate(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, transaction: &ExactObject,
    transaction_sha256: [u8; 32], grant: &IndexBuildGrant, kind: OfficialSearchKind,
) -> Result<u64> {
    observe_index_candidate(original, candidate, transaction, transaction_sha256,
        grant, IndexBuildKind::Search(kind), None, None, None).await
}

pub(crate) async fn observe_sdk_scalar_candidate(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, transaction: &ExactObject,
    transaction_sha256: [u8; 32], grant: &ScalarBuildGrant, fragments: &[(u32, u64)],
    assigned: &[(u32, Uuid)], residual: Option<(u32, u64)>,
) -> Result<u64> {
    require_sdk_fragment_scope(&original.manifest, fragments, residual, grant)?;
    if !assigned.iter().map(|(fragment, _)| fragment).eq(fragments.iter().map(|(fragment, _)| fragment)) {
        return Err(invalid("Observed SDK BTree roster differs from its original fragment assignment"));
    }
    observe_index_candidate(original, candidate, transaction, transaction_sha256, grant,
        IndexBuildKind::ScalarI64, None, Some(assigned), residual).await
}

/// Separate an unchanged prior ranked segment from the new physical CREATE output.
pub(super) fn split_official_create_roster<'a>(
    original: &[IndexMetadata], candidate: &'a [IndexMetadata], new_id: Uuid, kind: OfficialSearchKind,
) -> Result<&'a IndexMetadata> {
    if new_id.is_nil() || original.len() > 1 || candidate.len() != original.len() + 1 {
        return Err(invalid("Official CREATE lacks one new and at most one original contributor"));
    }
    let mut new = candidate.iter().filter(|segment| segment.uuid == new_id);
    let selected = new.next().ok_or_else(|| invalid("Official CREATE lacks its new exact segment"))?;
    if new.next().is_some() {
        return Err(invalid("Official CREATE repeats its new exact segment"));
    }
    kind.require_metadata(selected)?;
    if let Some(prior) = original.first() {
        let complementary = match kind {
            OfficialSearchKind::IvfFlatL2 { .. } => OfficialSearchKind::Utf8Bm25SimpleEnglishV15,
            OfficialSearchKind::Utf8Bm25SimpleEnglishV15 => OfficialSearchKind::IvfFlatL2 { dimensions: 1 },
        };
        complementary.require_metadata(prior)?;
        if selected.name == prior.name || selected.fields == prior.fields || selected.uuid == prior.uuid
            || !candidate.iter().any(|segment| segment == prior)
        {
            return Err(invalid("Official CREATE changed or aliased its original ranked index"));
        }
    }
    Ok(selected)
}

async fn observe_index_candidate(
    original: &SnapshotReadSession, candidate: &SnapshotReadSession, transaction: &ExactObject,
    transaction_sha256: [u8; 32], grant: &IndexBuildGrant, kind: IndexBuildKind, second: Option<Uuid>,
    sdk_roster: Option<&[(u32, Uuid)]>, residual: Option<(u32, u64)>,
) -> Result<u64> {
    use lance_table::transaction::Transaction;
    let (fragments, retained) = original.require_index_build(grant, kind).await?;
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
    let mut expected = match sdk_roster {
        Some(assigned) => assigned.iter().map(|(_, uuid)| *uuid).collect::<Vec<_>>(),
        None => [Some(grant.index_uuid), second].into_iter().flatten().collect::<Vec<_>>(),
    };
    expected.sort_unstable();
    let multi = expected.len() > 1;
    let roster_count = expected.len() + usize::from(retained.is_some());
    let page = candidate.index_inventory_page(candidate.manifest_sha256, 0, roster_count).await?;
    if page.total_segments != roster_count || page.next_offset.is_some() {
        return Err(invalid("Observed candidate differs from its original exact index roster"));
    }
    let retained = retained.cloned().into_iter().collect::<Vec<_>>();
    let new_segments = match kind {
        IndexBuildKind::ScalarI64 if page.segments.iter().map(|index| index.uuid).eq(expected.iter().copied()) =>
            page.segments,
        IndexBuildKind::ScalarI64 => return Err(invalid("Observed scalar roster differs from its exact contributors")),
        IndexBuildKind::Search(search) => std::slice::from_ref(
            split_official_create_roster(&retained, page.segments, grant.index_uuid, search)?),
    };
    let index = &new_segments[0];
    require_frozen_index_roster(base, new_segments, grant, kind, sdk_roster, residual.map(|(id, _)| id))?;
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
            if new_indices.as_slice() == new_segments && removed_indices.is_empty()) {
        return Err(invalid("Observed scalar transaction differs from its exact original segment"));
    }
    let paths = match kind {
        IndexBuildKind::ScalarI64 if residual.is_some() => candidate.plan_scalar_exact_residual(
            candidate.manifest_sha256, grant.field).await?,
        IndexBuildKind::ScalarI64 if multi => candidate.plan_scalar_contributors(
            candidate.manifest_sha256, grant.field, expected.len()).await?,
        IndexBuildKind::ScalarI64 => candidate.plan_indexed_i64(candidate.manifest_sha256, grant.field).await?,
        IndexBuildKind::Search(search) => candidate.plan_official_search(candidate.manifest_sha256, grant.field, search).await?,
    };
    let same_plan = if multi {
        paths.scalar_contributor_uuids().eq(expected.iter().map(Uuid::as_bytes))
    } else {
        paths.segment_uuid == grant.index_uuid
    };
    let mut retained_files = 0usize;
    for segment in &retained {
        for member in segment.files.as_ref().ok_or_else(|| invalid("Retained INDEX files are unavailable"))? {
            let path = original.objects.index_file_path(base, segment, member)?;
            if paths.objects.iter().any(|requirement| requirement.path == path) {
                return Err(invalid("Retained index file aliases a new CREATE dependency"));
            }
            // require_index_build independently verified this original member on this same scoped session.
            // Reopen on the candidate session, but do not charge another duplicate original-storage request.
            let before = original.objects.require(segment.base_id, &path)?.original_metadata();
            let after = candidate.objects.require(segment.base_id, &path)?.verify().await?;
            if before.location != after.location || before.version != after.version || before.e_tag != after.e_tag
                || before.size != member.size_bytes || after.size != member.size_bytes {
                return Err(invalid("Official CREATE changed the original exact INDEX physical version"));
            }
            retained_files += 1;
        }
    }
    if !same_plan || paths.rows != grant.rows
        || paths.objects.len().checked_add(retained_files) != Some(candidate.objects.receipts.len()) {
        return Err(invalid("Scalar candidate closure differs from the complete exact manifest dependencies"));
    }
    for required in &paths.objects {
        let receipt = candidate.objects.require(required.base, &required.path)?;
        if required.expected_bytes.is_some_and(|size| size != receipt.size()) {
            return Err(invalid("Observed scalar dependency differs from its immutable member"));
        }
    }
    match kind {
        IndexBuildKind::ScalarI64 if residual.is_some() => candidate.observe_scalar_i64_admitted_coverage(
            candidate.manifest_sha256, grant.field, &expected, residual.as_slice()).await
                .map(|(covered, _)| covered),
        IndexBuildKind::ScalarI64 if multi => candidate.observe_scalar_i64_roster(
            candidate.manifest_sha256, grant.field, &expected).await,
        IndexBuildKind::ScalarI64 => candidate.observe_scalar_i64_coverage(
            candidate.manifest_sha256, grant.field, grant.index_uuid).await,
        IndexBuildKind::Search(search) => candidate.observe_official_search_coverage(
            candidate.manifest_sha256, grant.field, grant.index_uuid, search).await,
    }
}
