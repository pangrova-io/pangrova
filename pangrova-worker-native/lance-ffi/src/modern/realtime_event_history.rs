//! Read-only official MemWAL history over one immutable original stage.
//! A shard version by itself is not a storage reference: the caller must join
//! every physical dependency under the existing frozen Dataset read authority.
use super::*;
use async_trait::async_trait;
use lance::{
    dataset::{
        builder::DatasetBuilder,
        mem_wal::{
            scanner::DatasetCache,
            util::{manifest_filename, pk_index_path, shard_base_path, shard_manifest_path, sstable_uri},
            relax_non_pk_nullability, schema_with_tombstone, DatasetMemWalExt, ShardManifestStore,
        },
    },
    session::Session,
    Dataset,
};
use lance_index::scalar::btree::BTREE_LOOKUP_NAME;
use lance_io::object_store::{ObjectStoreParams, ObjectStoreRegistry};
use lance_file::reader::FileReaderOptions;
use object_store::{GetOptions, ObjectStore};
use uuid::Uuid;

use crate::{
    modern_managed_read::CatalogReadResolver,
    realtime_event_memwal::{require_event_lance_schema, stream_retained_event_sdk,
        EventPublication, OriginalFragmentExtent, RetainedEventCursor},
    storage_sdk::scoped_lance_store,
};

#[path = "realtime_event_merge.rs"]
pub(crate) mod merge;

const SYSTEM_INDEX: &str = "__lance_mem_wal";
const BASE_URI: &str = "pangrova-exact://selected/";
const HASH_CHUNK_BYTES: u64 = 64 * 1024;

/// The original retained read roster supplies immutable object receipts. The
/// content SHA comes from the independently frozen source manifest for every
/// carrier. Rehash format metadata before parsing; immutable-version data
/// carriers retain their selected provider identity and are read by range.
#[derive(Clone)]
pub(crate) struct RetainedEventObject {
    pub(crate) object: ExactObject,
    pub(crate) content_sha256: [u8; 32],
    pub(crate) metadata: bool,
}

pub(crate) struct RetainedEventReadGrant {
    pub(crate) directory: String,
    pub(crate) shard: Uuid,
    pub(crate) shard_version: u64,
    pub(crate) writer_epoch: u64,
    pub(crate) extent: OriginalFragmentExtent,
    pub(crate) read_bytes: u64,
    pub(crate) decoded_bytes: usize,
}

/// An exact name derived from a real official fixed-version parent. The
/// alternate is only the second official naming scheme for this same v1.
pub(crate) struct RetainedEventRequirement {
    pub(crate) path: Path,
    pub(crate) alternate: Option<Path>,
    pub(crate) expected_bytes: Option<u64>,
    pub(crate) metadata: bool,
}

/// Only the SDK datasets opened from the fixed selected manifest locations.
#[derive(Debug)]
struct ExactSstableCache {
    owner: Arc<ExactReadOnlyStore>,
    single_generation: Option<u64>,
    datasets: HashMap<String, Arc<Dataset>>,
}

#[async_trait]
impl DatasetCache for ExactSstableCache {
    async fn get_or_open(&self, path: &str, _: Option<Arc<Session>>,
        _: Option<ObjectStoreParams>) -> Result<Arc<Dataset>> {
        self.datasets.get(path).cloned()
            .ok_or_else(|| invalid("SSTable is absent from the original retained shard manifest"))
    }

    async fn retain_paths(&self, _: &HashSet<String>) {
        // A fixed read invocation never transitions to another generation.
        // The entire private cache is retired with its original read session.
    }
}

struct PhysicalHistory {
    objects: HashMap<Path, RetainedEventObject>,
    required: HashSet<Path>,
    owner: Arc<ExactReadOnlyStore>,
    sdk: Arc<LanceStore>,
}

impl PhysicalHistory {
    fn new(objects: HashMap<Path, RetainedEventObject>, bytes: u64, metadata_bytes: u64)
        -> Result<Self> {
        if objects.is_empty() || objects.len() > MAX_PARTITION_REQUIREMENTS || bytes == 0
            || metadata_bytes == 0
            || objects.iter().any(|(path, entry)| path != entry.object.location()
                || entry.object.size() == 0) {
            return Err(invalid("Original retained event inventory exceeds its exact read grant"));
        }
        let total_metadata = objects.values().filter(|entry| entry.metadata)
            .try_fold(0u64, |sum, entry| sum.checked_add(entry.object.size()))
            .filter(|size| *size > 0 && *size <= metadata_bytes)
            .ok_or_else(|| invalid("Retained event physical metadata exceeds its original grant"))?;
        if total_metadata > bytes {
            return Err(invalid("Retained event metadata exceeds its total read grant"));
        }
        let receipts = objects.iter().map(|(path, entry)| (path.clone(), entry.object.clone()))
            .collect::<HashMap<_, _>>();
        let owner = Arc::new(ExactReadOnlyStore::with_inventory(receipts, bytes)?);
        let sdk = Arc::new(scoped_lance_store(owner.clone()));
        Ok(Self { objects, required: HashSet::new(), owner, sdk })
    }

    async fn require(&mut self, path: &Path, expected_bytes: Option<u64>, metadata: bool)
        -> Result<()> {
        let entry = self.objects.get(path)
            .ok_or_else(|| invalid("Original retained event physical dependency is absent"))?;
        if expected_bytes.is_some_and(|bytes| bytes != entry.object.size())
            || metadata != entry.metadata {
            return Err(invalid("Original retained event dependency differs from its physical receipt"));
        }
        if !self.required.insert(path.clone()) {
            return Ok(());
        }
        entry.object.verify().await?;
        if entry.metadata {
            let expected = entry.content_sha256;
            // Hash actual immutable bytes through the very same cumulative
            // read budget as the later official scanner and metadata parser.
            let mut digest = Sha256::new();
            let mut start = 0;
            while start < entry.object.size() {
                let end = start.saturating_add(HASH_CHUNK_BYTES).min(entry.object.size());
                let bytes = self.owner.get_opts(path, GetOptions {
                    range: Some((start..end).into()), ..Default::default()
                }).await?.bytes().await?;
                if bytes.len() as u64 != end - start {
                    return Err(invalid("Original retained event metadata byte length differs"));
                }
                digest.update(bytes);
                start = end;
            }
            if <[u8; 32]>::from(digest.finalize()) != expected {
                return Err(invalid("Original retained event metadata digest differs"));
            }
        }
        Ok(())
    }

    async fn require_or_plan(&mut self, path: &Path, expected_bytes: Option<u64>,
        metadata: bool, requirements: &mut Vec<RetainedEventRequirement>) -> Result<()> {
        if self.objects.contains_key(path) {
            self.require(path, expected_bytes, metadata).await
        } else {
            requirements.push(RetainedEventRequirement {
                path: path.clone(), alternate: None, expected_bytes, metadata,
            });
            Ok(())
        }
    }

    fn signed_size(&self, path: &Path) -> Result<u64> {
        self.objects.get(path).map(|entry| entry.object.size())
            .ok_or_else(|| invalid("Original retained event manifest receipt is absent"))
    }

    fn require_complete(&self) -> Result<()> {
        if self.required.len() != self.objects.len() {
            return Err(invalid("Original retained event inventory includes unrelated physical members"));
        }
        Ok(())
    }
}

fn leaf(value: &str) -> Result<&str> {
    if value.is_empty() || value.contains('/') || value.contains('\\')
        || Path::parse(value)?.as_ref() != value || matches!(value, "." | "..") {
        return Err(invalid("Official retained event metadata lacks a canonical member name"));
    }
    Ok(value)
}

fn manifest_location(root: &Path, path: &Path, version: u64, bytes: u64)
    -> Result<ManifestLocation> {
    let scheme = if ManifestNamingScheme::V2.manifest_path(root, version) == *path {
        ManifestNamingScheme::V2
    } else if ManifestNamingScheme::V1.manifest_path(root, version) == *path {
        ManifestNamingScheme::V1
    } else {
        return Err(invalid("Original retained event metadata differs from its exact SDK version"));
    };
    Ok(ManifestLocation { version, path: path.clone(), size: Some(bytes), naming_scheme: scheme,
        e_tag: None, identity: None, last_modified: None })
}

fn sstable_manifest_path(root: &Path, inventory: &PhysicalHistory,
    requirements: &mut Vec<RetainedEventRequirement>) -> Result<Option<Path>> {
    let first = ManifestNamingScheme::V1.manifest_path(root, 1);
    let second = ManifestNamingScheme::V2.manifest_path(root, 1);
    let a = inventory.objects.contains_key(&first);
    let b = inventory.objects.contains_key(&second);
    match (a, b) {
        (true, false) => Ok(Some(first)),
        (false, true) => Ok(Some(second)),
        (true, true) => Err(invalid("Original retained SSTable has more than one manifest location")),
        (false, false) => {
            requirements.push(RetainedEventRequirement {
                path: first, alternate: Some(second), expected_bytes: None, metadata: true,
            });
            Ok(None)
        }
    }
}

fn require_single_base(manifest: &Manifest) -> Result<()> {
    if manifest.branch.is_some() || !manifest.base_paths.is_empty()
        || manifest.has_managed_blobs() || manifest.fragments.iter()
            .any(|fragment| !fragment.overlays.is_empty() || fragment.has_spilled_row_lineage()) {
        return Err(invalid("Retained realtime event history has unqualified physical dependencies"));
    }
    require_readable_fragments(manifest)
}

async fn require_transaction(history: &mut PhysicalHistory, root: &Path, manifest: &Manifest,
    requirements: &mut Vec<RetainedEventRequirement>) -> Result<()> {
    if let Some(transaction) = manifest.transaction_file.as_ref() {
        let path = root.clone().join("_transactions").join(leaf(transaction)?);
        history.require_or_plan(&path, None, true, requirements).await?;
    }
    Ok(())
}

async fn open_exact_dataset(history: &mut PhysicalHistory, session: Arc<Session>,
    root: &Path, uri: String, path: &Path, version: u64, storage_schema: Option<&Schema>,
    accepted_base: Option<&ManifestLocation>) -> Result<Arc<Dataset>> {
    history.require(path, None, true).await?;
    let bytes = history.signed_size(path)?;
    let location = match accepted_base {
        // The original managed catalog prepares its *own* accepted manifest
        // name. The existing SnapshotReadSession validated that exact path
        // and membership; do not replace it with a guessed SDK _versions key.
        Some(location) if location.version == version && &location.path == path
            && location.size == Some(bytes) => location.clone(),
        Some(_) => return Err(invalid("Retained event accepted manifest location differs")),
        None => manifest_location(root, path, version, bytes)?,
    };
    let manifest = read_manifest(history.sdk.as_ref(), path, Some(bytes)).await?;
    require_single_base(&manifest)?;
    if manifest.version != version {
        return Err(invalid("Retained event SDK manifest version differs from its receipt"));
    }
    let index = read_manifest_indexes(history.sdk.as_ref(), &location, &manifest).await?;
    if let Some(expected) = storage_schema {
        // The official writer always adds _tombstone and widens non-PK
        // nullability in the persisted generation. Validate its actual
        // storage profile, not the logical 13-column base schema.
        manifest.schema.verify_primary_key()?;
        let keys = manifest.schema.unenforced_primary_key();
        let stored = Schema::from(&manifest.schema);
        if version != 1 || manifest.fragments.is_empty() || !index.is_empty()
            || keys.len() != 1 || keys[0].name != "event_id"
            || !same_storage_fields(expected, &stored) {
            return Err(invalid("Retained event SSTable differs from the official v1 storage profile"));
        }
    } else {
        require_event_lance_schema(&manifest.schema)?;
        if !matches!(version, 2 | 3) || (version == 2 && !manifest.fragments.is_empty())
            || (version == 3 && manifest.fragments.len() != 1) || !manifest.uses_stable_row_ids()
            || index.len() != 1 || index[0].name != SYSTEM_INDEX
            || !index[0].fields.is_empty() {
            return Err(invalid("Retained event base differs from the admitted MemWAL profile"));
        }
    }
    let resolver = Arc::new(CatalogReadResolver::new(root.clone(), location));
    let reader = DatasetBuilder::load_by_uri(session, Some(manifest),
        Some(FileReaderOptions::default()), uri, Some(version), history.sdk.clone(),
        root.clone(), resolver, None, None).await?;
    if reader.version_id() != version {
        return Err(invalid("Retained event SDK reopened a different manifest"));
    }
    Ok(Arc::new(reader))
}

fn same_storage_fields(expected: &Schema, stored: &Schema) -> bool {
    expected.fields().len() == stored.fields().len()
        && expected.fields().iter().zip(stored.fields()).all(|(a, b)|
            a.name() == b.name() && a.data_type() == b.data_type()
                && a.is_nullable() == b.is_nullable())
}

fn sstable_dependencies(root: &Path, manifest: &Manifest, manifest_path: &Path,
    manifest_sha256: [u8; 32]) -> Result<Vec<(Path, Option<u64>)>> {
    // Reuse the original official format path and deletion resolution. Its
    // snapshot identity comes from the actual verified SSTable manifest.
    let identity = manifest_sha256.iter().map(|byte| format!("{byte:02x}")).collect();
    let paths = AcceptedObjects {
        authority: SnapshotAuthority::verified(manifest_path.clone(), 1, identity),
        base_roots: HashMap::from([(None, root.clone())]),
        receipts: HashMap::new(),
    };
    let mut dependencies = Vec::new();
    for fragment in manifest.fragments.iter() {
        for file in &fragment.files {
            dependencies.push((paths.file_path(manifest, file)?,
                file.file_size_bytes.get().map(|size| size.get())));
        }
        if let Some(deletion) = fragment.deletion_file.as_ref().filter(|value| !value.is_inline()) {
            dependencies.push((paths.deletion_path(manifest, fragment.id, deletion)?, None));
        }
    }
    // The pinned official flush- and scanner-side PK/Bloom paths are not
    // entries in the standard manifest. Both must be carried by its cohort.
    let pk = pk_index_path(root);
    dependencies.push((pk.clone().join(BTREE_LOOKUP_NAME), None));
    // Official v15 BTree's second storage member; its constant is private.
    dependencies.push((pk.join("page_data.lance"), None));
    dependencies.push((root.clone().join("bloom_filter.bin"), None));
    Ok(dependencies)
}

async fn require_sstable(history: &mut PhysicalHistory, root: &Path,
    manifest_path: &Path, dataset: &Dataset, requirements: &mut Vec<RetainedEventRequirement>) -> Result<()> {
    let digest = history.objects.get(manifest_path).filter(|entry| entry.metadata)
        .map(|entry| entry.content_sha256)
        .ok_or_else(|| invalid("Original retained SSTable digest is absent"))?;
    for (path, size) in sstable_dependencies(root, dataset.manifest(), manifest_path, digest)? {
        history.require_or_plan(&path, size, false, requirements).await?;
    }
    Ok(())
}

enum HistoryOpen {
    Requirements(Vec<RetainedEventRequirement>),
    Ready { base: Arc<Dataset>, cache: Arc<ExactSstableCache> },
}

fn missing(history: &PhysicalHistory, mut requirements: Vec<RetainedEventRequirement>)
    -> Result<HistoryOpen> {
    // Any supplied receipt must already belong to metadata-derived members;
    // asking for the next immutable name cannot admit unrelated input.
    history.require_complete()?;
    if requirements.is_empty() || history.objects.len().saturating_add(requirements.len())
        > MAX_PARTITION_REQUIREMENTS {
        return Err(invalid("Retained event dependency planning exceeds its physical member bound"));
    }
    requirements.sort_unstable_by(|a, b| a.path.cmp(&b.path));
    if requirements.windows(2).any(|pair| pair[0].path == pair[1].path) {
        return Err(invalid("Official retained event requirements repeat a physical member"));
    }
    Ok(HistoryOpen::Requirements(requirements))
}

/// One exact official planner and consumer. The metadata-only phase reveals
/// only names required by an already held parent and fixed shard version.
async fn open_history(root: &Path, base_location: &ManifestLocation,
    physical: HashMap<Path, RetainedEventObject>, grant: &RetainedEventReadGrant,
    metadata_budget: u64) -> Result<HistoryOpen> {
    if grant.directory.trim().is_empty() || leaf(&grant.directory)? != grant.directory
        || grant.shard.is_nil() || grant.shard_version == 0 || grant.writer_epoch == 0
        || grant.decoded_bytes == 0 || grant.decoded_bytes > MAX_DECODED_BYTES {
        return Err(invalid("Retained event history requires an exact original read grant"));
    }
    let mut history = PhysicalHistory::new(physical, grant.read_bytes, metadata_budget)?;
    let cache_bytes = usize::try_from(metadata_budget).map_err(|_| invalid("Metadata cache size"))?
        .min(grant.decoded_bytes);
    let session = Arc::new(Session::new(0, cache_bytes,
        Arc::new(ObjectStoreRegistry::empty())));
    let base = open_exact_dataset(&mut history, session.clone(), root,
        BASE_URI.to_owned(), &base_location.path, base_location.version, None, Some(base_location)).await?;
    let logical = Schema::from(base.schema());
    let storage_schema = relax_non_pk_nullability(&schema_with_tombstone(&logical),
        &["event_id".to_owned()]);
    let details = base.mem_wal_index_details().await?
        .ok_or_else(|| invalid("Original retained event MemWAL index is absent"))?;
    if details.dir_id != grant.directory || !details.sharding_specs.is_empty() {
        return Err(invalid("Original retained event directory differs from its accepted index"));
    }
    let mut requirements = Vec::new();
    if base.version_id() == 3 {
        if details.compacted_sstables.len() != 1 || details.compacted_sstables[0].shard_id.is_nil() {
            return Err(invalid("Merged realtime base lacks its original exact generation"));
        }
        // The original catalog has both receipts. Never turn either one
        // into a mutable head lookup in the provider dependency planner.
        merge::require_base_members(&mut history, root, base.manifest()).await?;
    } else {
        if !details.compacted_sstables.is_empty() {
            return Err(invalid("Initial realtime base cannot hide compacted generations"));
        }
        let transaction = base.manifest().transaction_file.as_deref()
            .ok_or_else(|| invalid("Original realtime initialization lacks its transaction"))?;
        let path = root.clone().join("_transactions").join(leaf(transaction)?);
        // The initialization sidecar was independently sealed by the same
        // catalog publication as the base. Never discover a replacement head.
        history.require(&path, None, true).await?;
    }
    let shard_path = shard_manifest_path(root, &grant.directory, &grant.shard)
        .join(manifest_filename(grant.shard_version));
    history.require_or_plan(&shard_path, None, true, &mut requirements).await?;
    if !history.objects.contains_key(&shard_path) {
        return missing(&history, requirements);
    }
    let store = ShardManifestStore::new(history.sdk.clone(), root, &grant.directory,
        grant.shard, 16);
    let shard = store.read_version(grant.shard_version).await?;
    if shard.shard_id != grant.shard || shard.version != grant.shard_version
        || shard.writer_epoch != grant.writer_epoch || shard.shard_spec_id != 0
        || shard.sstables.is_empty() || shard.sstables.len() > MAX_PARTITION_REQUIREMENTS {
        return Err(invalid("Retained event shard manifest differs from its exact original scope"));
    }
    let mut cache = HashMap::new();
    let mut generations = HashSet::new();
    for sstable in &shard.sstables {
        if !generations.insert(sstable.generation) {
            return Err(invalid("Retained event shard contains repeated generations"));
        }
        let folder = leaf(&sstable.path)?;
        let member = shard_base_path(root, &grant.directory, &grant.shard).join(folder);
        let Some(path) = sstable_manifest_path(&member, &history, &mut requirements)? else {
            continue;
        };
        let uri = sstable_uri(base.uri(), &grant.directory, &grant.shard, folder);
        let opened = open_exact_dataset(&mut history, session.clone(), &member,
            uri.clone(), &path, 1, Some(storage_schema.as_ref()), None).await?;
        require_transaction(&mut history, &member, opened.manifest(), &mut requirements).await?;
        require_sstable(&mut history, &member, &path, opened.as_ref(), &mut requirements).await?;
        if cache.insert(uri, opened).is_some() {
            return Err(invalid("Retained event shard contains repeated SSTable members"));
        }
    }
    if !requirements.is_empty() {
        return missing(&history, requirements);
    }
    history.require_complete()?;
    Ok(HistoryOpen::Ready { base, cache: Arc::new(ExactSstableCache { datasets: cache, owner: history.owner,
        single_generation: (shard.sstables.len() == 1).then(|| shard.sstables[0].generation) }) })
}

async fn stream_history(root: &Path, base_location: &ManifestLocation,
    physical: HashMap<Path, RetainedEventObject>, grant: &RetainedEventReadGrant,
    metadata_budget: u64, expected: RecordBatch,
    output: &mut (dyn FnMut(&RecordBatch) -> Result<()> + Send)) -> Result<EventPublication> {
    let HistoryOpen::Ready { base, cache } = open_history(root, base_location, physical,
        grant, metadata_budget).await? else {
        return Err(invalid("Retained event data requires a complete frozen receipt inventory"));
    };
    // The SDK's default SSTable cache opens paths with an implicit latest
    // lookup. This fixed cache returns only the already-opened exact v1 members.
    stream_retained_event_sdk(base, root, &grant.directory, grant.shard, expected,
        grant.extent, grant.decoded_bytes, grant.shard_version, grant.writer_epoch,
        cache, output).await
}

impl SnapshotReadSession {
    fn retained_event_inventory(&self, task: &Arc<JoinedReadTask>,
        mut physical: HashMap<Path, RetainedEventObject>, grant: &RetainedEventReadGrant)
        -> Result<(ManifestLocation, HashMap<Path, RetainedEventObject>)> {
        if !matches!(self.manifest.version, 2 | 3) || !self.objects.receipts.is_empty()
            || grant.decoded_bytes > self.decoded_budget || grant.extent.rows as u64 > self.row_budget {
            return Err(invalid("Original retained event read exceeds its accepted base grant"));
        }
        require_joined_read_sources(task, &self.manifest_object,
            physical.values().map(|entry| &entry.object))?;
        let manifest_path = self.manifest_object.location();
        if physical.insert(manifest_path.clone(), RetainedEventObject {
            object: self.manifest_object.clone(), content_sha256: self.manifest_sha256, metadata: true,
        }).is_some() {
            return Err(invalid("Retained event inventory repeats its accepted base manifest"));
        }
        let location = ManifestLocation {
            version: self.manifest.version, path: manifest_path.clone(),
            size: Some(self.manifest_object.size()), naming_scheme: ManifestNamingScheme::V1,
            e_tag: None, identity: Some(self.membership.id().to_owned()), last_modified: None,
        };
        task.require_active()?;
        Ok((location, physical))
    }

    /// Reveal only dependencies from an actual fixed SDK parent. Empty
    /// requirements means the complete roster reopens; data proof is separate.
    pub(crate) async fn plan_realtime_event_history(&self, task: &Arc<JoinedReadTask>,
        physical: HashMap<Path, RetainedEventObject>, grant: &RetainedEventReadGrant)
        -> Result<Vec<RetainedEventRequirement>> {
        let (location, physical) = self.retained_event_inventory(task, physical, grant)?;
        let result = open_history(self.objects.root(None)?, &location, physical, grant,
            self.metadata_budget).await?;
        task.require_active()?;
        Ok(match result {
            HistoryOpen::Requirements(requirements) => requirements,
            HistoryOpen::Ready { .. } => Vec::new(),
        })
    }

    /// Existing pull-based Native/Velox cursor, over exactly the same
    /// complete original provider inventory. No result batch is materialized
    /// until the selected reader consumes its next bounded key group.
    pub(crate) async fn open_realtime_event_history_cursor(&self, task: &Arc<JoinedReadTask>,
        physical: HashMap<Path, RetainedEventObject>, grant: &RetainedEventReadGrant,
        expected: RecordBatch) -> Result<RetainedEventCursor> {
        if expected.num_rows() != grant.extent.rows {
            return Err(invalid("Original retained event stage rows differ from the read grant"));
        }
        let (location, physical) = self.retained_event_inventory(task, physical, grant)?;
        let root = self.objects.root(None)?.clone();
        let HistoryOpen::Ready { base, cache } = open_history(&root, &location, physical,
            grant, self.metadata_budget).await? else {
            return Err(invalid("Retained event cursor requires a complete frozen receipt inventory"));
        };
        let cursor = RetainedEventCursor::open(base, root, grant.directory.clone(), grant.shard,
            expected, grant.extent, grant.decoded_bytes, grant.shard_version, grant.writer_epoch,
            cache).await?;
        task.require_active()?;
        Ok(cursor)
    }

    /// Every original provider receipt and the base manifest must belong to
    /// the same already-admitted read task (not to a publication identity).
    pub(crate) async fn stream_realtime_event_history(&self, task: &Arc<JoinedReadTask>,
        physical: HashMap<Path, RetainedEventObject>, grant: &RetainedEventReadGrant,
        expected: RecordBatch, output: &mut (dyn FnMut(&RecordBatch) -> Result<()> + Send))
        -> Result<EventPublication> {
        if expected.num_rows() != grant.extent.rows {
            return Err(invalid("Original retained event stage rows differ from the read grant"));
        }
        let (location, physical) = self.retained_event_inventory(task, physical, grant)?;
        let mut sink = |batch: &RecordBatch| {
            task.require_active()?;
            output(batch)?;
            task.require_active()?;
            Ok(())
        };
        let history = stream_history(self.objects.root(None)?, &location, physical,
            grant, self.metadata_budget, expected, &mut sink).await?;
        task.require_active()?;
        Ok(history)
    }
}

#[cfg(test)]
async fn fixture_manifest_path(store: &Arc<dyn ObjectStore>, root: &Path, version: u64)
    -> Result<Path> {
    let mut selected = None;
    for scheme in [ManifestNamingScheme::V1, ManifestNamingScheme::V2] {
        let path = scheme.manifest_path(root, version);
        match store.get_opts(&path, GetOptions { head: true, ..Default::default() }).await {
            Ok(_) => {
                if selected.replace(path).is_some() {
                    return Err(invalid("Fixture produced two official version paths"));
                }
            }
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    selected.ok_or_else(|| invalid("Official fixture manifest is absent"))
}

#[cfg(test)]
async fn fixture_add(store: &Arc<dyn ObjectStore>, inventory: &mut HashMap<Path, RetainedEventObject>,
    path: &Path, metadata: bool) -> Result<[u8; 32]> {
    let receipt = store.get_opts(path, GetOptions { head: true, ..Default::default() }).await?.meta;
    let object = ExactObject::new(store.clone(), receipt, HASH_CHUNK_BYTES as usize)?;
    let mut digest = Sha256::new();
    let mut stream = object.stream_range(0..object.size(), HASH_CHUNK_BYTES as usize).await?;
    while let Some(chunk) = stream.try_next().await? { digest.update(chunk); }
    let content_sha256: [u8; 32] = digest.finalize().into();
    if inventory.insert(path.clone(), RetainedEventObject { object, content_sha256, metadata }).is_some() {
        return Err(invalid("Official fixture emitted a repeated dependency"));
    }
    Ok(content_sha256)
}

/// Test oracle: the official local writer produced both earlier and later
/// frozen versions. Build the earlier inventory from the actual old shard
/// and v1 member SDK manifests, then exercise the production read-only SDK
/// code. Local fixture ETags are not production immutable provider claims.
#[cfg(test)]
pub(crate) async fn fixture_stream_history(dataset: &Dataset, root: &Path,
    grant: &RetainedEventReadGrant, expected: RecordBatch,
    output: &mut (dyn FnMut(&RecordBatch) -> Result<()> + Send)) -> Result<EventPublication> {
    let sdk = dataset.object_store(None).await?;
    let fixture = sdk.inner.clone();
    let mut inventory = HashMap::new();
    let version = dataset.version_id();
    let base = fixture_manifest_path(&fixture, root, version).await?;
    fixture_add(&fixture, &mut inventory, &base, true).await?;
    if let Some(tx) = dataset.manifest().transaction_file.as_ref() {
        fixture_add(&fixture, &mut inventory, &root.clone().join("_transactions").join(leaf(tx)?),
            true).await?;
    }
    let shard_path = shard_manifest_path(root, &grant.directory, &grant.shard)
        .join(manifest_filename(grant.shard_version));
    fixture_add(&fixture, &mut inventory, &shard_path, true).await?;
    let shard = ShardManifestStore::new(sdk.clone(), root, &grant.directory, grant.shard, 16)
        .read_version(grant.shard_version).await?;
    for generation in &shard.sstables {
        let member = shard_base_path(root, &grant.directory, &grant.shard).join(leaf(&generation.path)?);
        let manifest_path = fixture_manifest_path(&fixture, &member, 1).await?;
        let digest = fixture_add(&fixture, &mut inventory, &manifest_path, true).await?;
        let manifest = read_manifest(sdk.as_ref(), &manifest_path,
            Some(inventory[&manifest_path].object.size())).await?;
        if let Some(tx) = manifest.transaction_file.as_ref() {
            fixture_add(&fixture, &mut inventory,
                &member.clone().join("_transactions").join(leaf(tx)?), true).await?;
        }
        for (path, _) in sstable_dependencies(&member, &manifest, &manifest_path, digest)? {
            fixture_add(&fixture, &mut inventory, &path, false).await?;
        }
    }
    let location = manifest_location(root, &base, version, inventory[&base].object.size())?;
    // Exercise the actual parent-first Native planning loop. The test oracle
    // lends only an independently observed exact receipt when the SDK asks
    // for its fixed name (never discover a later shard or list a directory).
    let mut selected = HashMap::from([(base.clone(), inventory[&base].clone())]);
    assert!(open_history(root, &location, selected.clone(), grant, 4 << 20).await.is_err());
    let transaction = dataset.manifest().transaction_file.as_deref()
        .ok_or_else(|| invalid("Fixture initialization lacks its original transaction"))?;
    let path = root.clone().join("_transactions").join(leaf(transaction)?);
    selected.insert(path.clone(), inventory[&path].clone());
    if version == 3 {
        assert!(open_history(root, &location, selected.clone(), grant, 4 << 20).await.is_err());
        let file = &dataset.manifest().fragments[0].files[0];
        let path = root.clone().join("data").join(leaf(&file.path)?);
        fixture_add(&fixture, &mut inventory, &path, false).await?;
        selected.insert(path.clone(), inventory[&path].clone());
    }
    let mut complete = false;
    for _ in 0..4 {
        match open_history(root, &location, selected.clone(), grant, 4 << 20).await? {
            HistoryOpen::Ready { .. } => { complete = true; break; }
            HistoryOpen::Requirements(requirements) => {
                for need in requirements {
                    let path = if inventory.contains_key(&need.path) {
                        need.path
                    } else {
                        need.alternate.ok_or_else(|| invalid("Fixture lacks its exact planned member"))?
                    };
                    let member = inventory.get(&path)
                        .ok_or_else(|| invalid("Fixture oracle lacks its actual required receipt"))?;
                    if member.metadata != need.metadata
                        || need.expected_bytes.is_some_and(|bytes| bytes != member.object.size())
                        || selected.insert(path, member.clone()).is_some() {
                        return Err(invalid("Fixed SDK fixture planning differs from its physical roster"));
                    }
                }
            }
        }
    }
    if !complete || selected.len() != inventory.len() {
        return Err(invalid("Fixed SDK fixture planning did not close its complete physical cohort"));
    }
    let proof = stream_history(root, &location, selected.clone(), grant, 4 << 20,
        expected.clone(), output).await?;
    if version == 2 {
        crate::modern_selected_read_ffi::fixture_ffi(root, &location, selected.clone(), grant, expected.clone())
            .await.map_err(invalid)?;
        merge::qualify_candidate(root, &location, selected.clone(), grant, expected.clone()).await?;
    }
    let HistoryOpen::Ready { base, cache } = open_history(root, &location, selected,
        grant, 4 << 20).await? else {
        return Err(invalid("Fixed SDK fixture cursor has no complete roster"));
    };
    let mut cursor = RetainedEventCursor::open(base, root.clone(), grant.directory.clone(),
        grant.shard, expected.clone(), grant.extent, grant.decoded_bytes, grant.shard_version,
        grant.writer_epoch, cache).await?;
    let mut offset = 0usize;
    let mut pages = 0usize;
    while let Some(page) = cursor.next(37).await? {
        if page.num_rows() == 0 || page.num_rows() > 37
            || page.num_rows() > expected.num_rows() - offset {
            return Err(invalid("Fixed SDK pull cursor exceeded its exact page size"));
        }
        let wanted = expected.slice(offset, page.num_rows());
        if wanted.columns().iter().zip(page.columns()).any(|(a, b)| a.to_data() != b.to_data()) {
            return Err(invalid("Fixed SDK pull cursor returned different original event data"));
        }
        offset += page.num_rows();
        pages += 1;
    }
    if offset != expected.num_rows() || pages < 2 {
        return Err(invalid("Fixed SDK pull cursor failed to consume all historical rows"));
    }
    Ok(proof)
}
