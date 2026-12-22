//! Prepare an unpublished official MemWAL base from the complete first
//! generation. A frozen history grant alone cannot authorize publication.
use super::*;
use lance::dataset::{MergeInsertBuilder, WhenNotMatched};
use lance_table::{
    format::{pb, ManifestBuildConfig},
    io::commit::write_manifest_file_to_path,
    system_index::mem_wal::{load_mem_wal_index_details, CompactedSsTable},
    transaction::{validate_operation, Operation, TransactionBuilder},
};
use object_store::ObjectStoreExt;
use prost::Message;
use std::path::Path as FsPath;

use crate::{
    write::snapshot_change::FrozenSnapshotCandidate,
    write::private_generated_stage::{GeneratedStageOverlay, GeneratedStageStore},
};

#[derive(Clone)]
pub(crate) struct MergeGrant {
    pub(crate) transaction_uuid: Uuid,
    pub(crate) intent: String,
    pub(crate) timestamp_nanos: u128,
    pub(crate) metadata_bytes: u64,
    pub(crate) data_bytes: u64,
    pub(crate) observation_bytes: u64,
}

pub(crate) struct EventMergeCandidate {
    pub(crate) frozen: FrozenSnapshotCandidate,
    pub(crate) relative: String,
    pub(crate) data: ExactObject,
    pub(crate) data_sha256: [u8; 32],
    owner: Arc<GeneratedStageStore>,
}

impl EventMergeCandidate {
    pub(crate) fn retire(&self) -> Result<()> {
        if Arc::strong_count(&self.owner) != 2 {
            return Err(invalid("Realtime merge data transfers have not joined"));
        }
        self.owner.retire().map_err(invalid)
    }
}

pub(super) async fn require_base_members(history: &mut PhysicalHistory, root: &Path,
    manifest: &Manifest) -> Result<()> {
    let [fragment] = manifest.fragments.as_slice() else {
        return Err(invalid("Realtime merged history requires a single original fragment"));
    };
    if fragment.files.len() != 1 || fragment.deletion_file.is_some()
        || fragment.physical_rows != Some(manifest.next_row_id as usize)
        || manifest.next_row_id == 0 || manifest.next_row_id > crate::realtime::event_memwal::MAX_EVENTS as u64 {
        return Err(invalid("Realtime merged history differs from its original physical extent"));
    }
    let file = &fragment.files[0];
    if file.base_id.is_some() || !file.path.ends_with(".lance") {
        return Err(invalid("Realtime merged history requires an original ordinary carrier"));
    }
    let size = file.file_size_bytes.get().map(|value| value.get())
        .ok_or_else(|| invalid("Merged realtime history lacks its original data length"))?;
    let path = root.clone().join("data").join(leaf(&file.path)?);
    history.require(&path, Some(size), false).await?;
    let transaction = manifest.transaction_file.as_deref()
        .filter(|name| name.starts_with("2-") && name.ends_with(".txn"))
        .ok_or_else(|| invalid("Merged realtime history lacks its original sidecar"))?;
    let path = root.clone().join("_transactions").join(leaf(transaction)?);
    history.require(&path, None, true).await
}

fn verify_marker(indices: &[IndexMetadata], directory: &str, marker: &CompactedSsTable) -> Result<()> {
    if indices.len() != 1 || indices[0].name != SYSTEM_INDEX || !indices[0].fields.is_empty() {
        return Err(invalid("Realtime merge changed the system index roster"));
    }
    let details = load_mem_wal_index_details(indices[0].clone())?;
    if details.dir_id != directory || !details.sharding_specs.is_empty()
        || details.compacted_sstables.as_slice() != std::slice::from_ref(marker) {
        return Err(invalid("Realtime merge marker differs from its exact original generation"));
    }
    Ok(())
}

async fn freeze(original: &Manifest, source_manifest_sha256: [u8; 32],
    indices: Vec<IndexMetadata>, operation: Operation, rows: usize,
    directory: &str, marker: &CompactedSsTable, grant: &MergeGrant) -> Result<FrozenSnapshotCandidate> {
    validate_operation(Some(original), &operation)?;
    let transaction_uuid = grant.transaction_uuid.hyphenated().to_string();
    let transaction_file = format!("2-{transaction_uuid}.txn");
    let transaction = TransactionBuilder::new(2, operation).uuid(transaction_uuid.clone())
        .tag(Some(grant.intent.clone())).build();
    let config = ManifestBuildConfig::new().with_timestamp_nanos(grant.timestamp_nanos)
        .with_use_stable_row_ids(true)
        .with_activate_non_reusable_field_ids(original.uses_non_reusable_field_ids())
        .with_disable_transaction_file(false);
    let (mut candidate, indices) = transaction.build_manifest(Some(original), indices, &transaction_file, &config)?;
    verify_marker(&indices, directory, marker)?;
    let transaction_bytes = pb::Transaction::try_from(&transaction)?.encode_to_vec();
    let remaining = grant.metadata_bytes.checked_sub(transaction_bytes.len() as u64)
        .filter(|bytes| *bytes > 0).ok_or_else(|| invalid("Realtime merge metadata exceeds its grant"))?;
    let path = Path::from("realtime-merge.manifest");
    let store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(path.clone(), remaining));
    let sdk = scoped_lance_store(store.clone());
    let written = write_manifest_file_to_path(&sdk, &mut candidate, Some(indices), &path,
        Some(lance_table::format::Transaction::try_from(&transaction)?)).await?;
    let size = store.head(&path).await?.size;
    if size == 0 || size > remaining || size != written.size as u64 {
        return Err(invalid("Realtime base manifest differs from its closed metadata extent"));
    }
    let reopened = read_manifest(&sdk, &path, Some(size)).await?;
    require_event_lance_schema(&reopened.schema)?;
    if reopened.version != 3 || !reopened.uses_stable_row_ids()
        || reopened.next_row_id != rows as u64 || reopened.fragments.len() != 1
        || reopened.fragments != candidate.fragments
        || reopened.schema.fields != original.schema.fields || reopened.schema.metadata != original.schema.metadata
        || reopened.config != original.config || reopened.table_metadata != original.table_metadata
        || reopened.tag.as_ref() != Some(&grant.intent) || reopened.timestamp_nanos != grant.timestamp_nanos
        || reopened.transaction_file.as_ref() != Some(&transaction_file) {
        return Err(invalid("Realtime base reopen contradicts its original transaction"));
    }
    let location = ManifestLocation { version: 3, path: path.clone(), size: Some(size),
        naming_scheme: ManifestNamingScheme::V2, e_tag: None, identity: Some(grant.intent.clone()),
        last_modified: None };
    let reopened_indices = read_manifest_indexes(&sdk, &location, &reopened).await?;
    verify_marker(&reopened_indices, directory, marker)?;
    let bytes = store.get(&path).await?.bytes().await?;
    if bytes.len() as u64 != size { return Err(invalid("Realtime merge manifest changed size")); }
    Ok(FrozenSnapshotCandidate {
        source_manifest_sha256, candidate_manifest_sha256: Sha256::digest(&bytes).into(),
        transaction_sha256: Sha256::digest(&transaction_bytes).into(), version: 3,
        publication_intent_id: grant.intent.clone(), transaction_uuid, transaction_file,
        transaction_bytes, manifest_bytes: bytes.to_vec(),
    })
}

/// Verify the entire exact SSTable before marking it compacted. A point lookup
/// alone proves presence, not absence of unrelated or uncommitted extra rows.
async fn verify_original(root: &Path, location: &ManifestLocation,
    physical: HashMap<Path, RetainedEventObject>, read: &RetainedEventReadGrant,
    expected: &RecordBatch, grant: &MergeGrant) -> Result<VerifiedGeneration> {
    if location.version != 2 || grant.transaction_uuid.is_nil() || grant.intent.len() != 64
        || !grant.intent.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || grant.timestamp_nanos == 0 || grant.metadata_bytes == 0 || grant.metadata_bytes > 8 << 20
        || expected.num_rows() != read.extent.rows || expected.num_rows() == 0
        || grant.data_bytes == 0 || grant.data_bytes > 256 << 20
        || grant.observation_bytes == 0 || grant.observation_bytes > 512 << 20 {
        return Err(invalid("Realtime merge requires an admitted original stage and output grant"));
    }
    let input = physical.get(&location.path).cloned()
        .ok_or_else(|| invalid("Realtime merge requires its exact accepted base"))?;
    let reserved = physical.keys().cloned().collect();
    let HistoryOpen::Ready { base, cache } = open_history(root, location, physical, read,
        grant.metadata_bytes).await? else {
        return Err(invalid("Realtime merge requires a complete frozen input inventory"));
    };
    let generation = cache.single_generation
        .ok_or_else(|| invalid("Realtime merge requires a single complete initial generation"))?;
    let marker = CompactedSsTable::new(read.shard, generation);
    let details = base.mem_wal_index_details().await?
        .ok_or_else(|| invalid("Realtime merge requires the initialized system index"))?;
    let sstable = cache.datasets.values().next().ok_or_else(|| invalid("Missing realtime SSTable"))?;
    let rows = expected.num_rows();
    if !details.compacted_sstables.is_empty() || base.manifest().next_row_id != 0
        || sstable.count_rows(None).await? != rows {
        return Err(invalid("Realtime merge must cover the complete first generation"));
    }
    let source = cache.owner.clone();
    let manifest = base.manifest().clone();
    let proof = stream_retained_event_sdk(base, root, &read.directory, read.shard, expected.clone(),
        read.extent, read.decoded_bytes, read.shard_version, read.writer_epoch, cache,
        &mut |_| Ok(())).await?;
    if proof.base_version != 2 || proof.matched_rows != rows || proof.inserted_rows != 0 {
        return Err(invalid("Realtime merge original stage verification is incomplete"));
    }

    Ok(VerifiedGeneration {source, reserved, marker, manifest, source_manifest_sha256: input.content_sha256})
}

struct VerifiedGeneration {
    manifest: Manifest,
    source: Arc<ExactReadOnlyStore>,
    reserved: HashSet<Path>,
    marker: CompactedSsTable,
    source_manifest_sha256: [u8; 32],
}

fn data_file(operation: &Operation, marker: &CompactedSsTable, directory: &str, rows: usize)
    -> Result<(String, u64)> {
    let file = match operation {
        Operation::Update {removed_fragment_ids, updated_fragments, new_fragments,
            compacted_sstables, mem_wal_dir_id, ..}
            if removed_fragment_ids.is_empty() && updated_fragments.is_empty() && new_fragments.len() == 1
                && new_fragments[0].deletion_file.is_none() && new_fragments[0].physical_rows == Some(rows)
                && new_fragments[0].files.len() == 1 && mem_wal_dir_id.as_deref() == Some(directory)
                && compacted_sstables.as_slice() == std::slice::from_ref(marker) => &new_fragments[0].files[0],
        _ => return Err(invalid("Uncommitted realtime operation differs from its exact generation")),
    };
    let relative = format!("data/{}", leaf(&file.path)?);
    let size = file.file_size_bytes.get().map(|length| length.get())
        .ok_or_else(|| invalid("Realtime merge requires the actual closed file length"))?;
    if !relative.ends_with(".lance") || file.base_id.is_some() {
        return Err(invalid("Merged data requires an ordinary file below the admitted root"));
    }
    Ok((relative, size))
}

async fn prepare(root: &Path, location: &ManifestLocation,
    physical: HashMap<Path, RetainedEventObject>, read: &RetainedEventReadGrant,
    expected: RecordBatch, spill: &FsPath, grant: &MergeGrant) -> Result<EventMergeCandidate> {
    let rows = expected.num_rows();
    let VerifiedGeneration {source, reserved, marker, manifest: original, source_manifest_sha256} =
        verify_original(root, location, physical, read, &expected, grant).await?;
    // Only the empty base manifest and a fresh bounded private data prefix
    // reach the writer. No provider mutation or SDK latest lookup is allowed.
    let output = GeneratedStageStore::new_rewrite(spill, grant.data_bytes, 1).map_err(invalid)?;
    let overlay = Arc::new(GeneratedStageOverlay::new(source, HashSet::from([location.path.clone()]),
        reserved, root.clone(), output.clone()));
    let sdk = Arc::new(scoped_lance_store(overlay));
    let indices = read_manifest_indexes(&sdk, location, &original).await?;
    let resolver = Arc::new(CatalogReadResolver::new(root.clone(), location.clone()));
    let writer = Arc::new(DatasetBuilder::load_by_uri(
        Arc::new(Session::new(0, grant.metadata_bytes as usize, Arc::new(ObjectStoreRegistry::empty()))),
        Some(original.clone()), Some(FileReaderOptions::default()), BASE_URI.to_owned(),
        Some(2), sdk, root.clone(), resolver, None, None).await?);
    let merged = MergeInsertBuilder::try_new(writer, vec!["event_id".to_owned()])?
        .when_not_matched(WhenNotMatched::InsertAll)
        .mark_sstables_as_compacted(read.directory.clone(), vec![marker.clone()])
        .try_build()?.execute_uncommitted_batches(vec![expected]).await?;
    if merged.stats.num_inserted_rows != rows as u64 || merged.stats.num_updated_rows != 0
        || merged.stats.num_deleted_rows != 0 || merged.transaction.read_version != 2 {
        return Err(invalid("Realtime merge returned an unexpected mutation"));
    }
    let operation = merged.transaction.operation;
    let (relative, file_bytes) = data_file(&operation, &marker, &read.directory, rows)?;
    let ledger = output.seal_rewrite()?;
    let (path, size) = ledger.first_key_value().ok_or_else(|| invalid("Missing merged data file"))?;
    if ledger.len() != 1 || output.relative(path)? != relative || file_bytes != *size {
        return Err(invalid("Merged data carrier differs from its sealed output ledger"));
    }
    let metadata = crate::table::control_metadata::observe(output.as_ref(), path, None).await?;
    if metadata.size != *size { return Err(invalid("Merged data carrier changed size")); }
    let data = ExactObject::new(output.clone(), metadata, HASH_CHUNK_BYTES as usize)?;
    let data_sha256 = super::super::ordinary_compaction::exact_digest(&data).await?;
    let frozen = freeze(&original, source_manifest_sha256, indices, operation, rows, &read.directory,
        &marker, grant).await?;
    Ok(EventMergeCandidate { frozen, relative, data, data_sha256, owner: output })
}

/// The observer owns independent exact receipts for all three outputs. Reopen
/// both SDK transaction encodings, validate the original marker and compare
/// typed event images even when the merge writer changed physical row order.
async fn observe(root: &Path, location: &ManifestLocation, physical: HashMap<Path, RetainedEventObject>,
    read: &RetainedEventReadGrant, expected: RecordBatch, grant: &MergeGrant,
    outputs: HashMap<Path, RetainedEventObject>) -> Result<()> {
    use crate::realtime::event_memwal::{event_positions, compare_row};
    let original = verify_original(root, location, physical, read, &expected, grant).await?;
    let manifest_path = root.clone().join("_pangrova").join("prepared").join(format!("{}.manifest", grant.intent));
    let transaction_id = grant.transaction_uuid.hyphenated().to_string();
    let transaction_file = format!("2-{transaction_id}.txn");
    let transaction_path = root.clone().join("_transactions").join(transaction_file.as_str());
    if outputs.len() != 3 || outputs.iter().any(|(path, item)| original.reserved.contains(path)
        || path != item.object.location()) {
        return Err(invalid("Realtime merge requires three fresh, distinct original receipts"));
    }
    let candidate = outputs.get(&manifest_path).filter(|entry| entry.metadata)
        .ok_or_else(|| invalid("Missing exact realtime manifest receipt"))?;
    let sidecar = outputs.get(&transaction_path).filter(|entry| entry.metadata)
        .ok_or_else(|| invalid("Missing exact realtime transaction receipt"))?;
    let (manifest, transaction) = super::super::transaction_observe::reopen_exact_transaction_artifacts(
        &candidate.object, candidate.content_sha256, &sidecar.object, sidecar.content_sha256,
        grant.metadata_bytes).await?;
    let rows = expected.num_rows();
    require_single_base(&manifest)?;
    require_event_lance_schema(&manifest.schema)?;
    if transaction.read_version != 2 || transaction.uuid != transaction_id
        || transaction.tag.as_ref() != Some(&grant.intent)
        || manifest.version != 3 || manifest.tag.as_ref() != Some(&grant.intent)
        || manifest.transaction_file.as_ref() != Some(&transaction_file)
        || manifest.timestamp_nanos != grant.timestamp_nanos || !manifest.uses_stable_row_ids()
        || manifest.next_row_id != rows as u64 || manifest.fragments.len() != 1
        || manifest.fragments[0].deletion_file.is_some() || manifest.fragments[0].physical_rows != Some(rows)
        || manifest.fragments[0].files.len() != 1 {
        return Err(invalid("Reopened realtime artifacts differ from their original merge grant"));
    }
    let (relative, size) = data_file(&transaction.operation, &original.marker, &read.directory, rows)?;
    // Re-derive stable row IDs and every fragment field from the v2 source
    // and the independently reopened transaction, never from the candidate.
    let source = scoped_lance_store(original.source);
    let indices = read_manifest_indexes(&source, location, &original.manifest).await?;
    validate_operation(Some(&original.manifest), &transaction.operation)?;
    let config = ManifestBuildConfig::new().with_timestamp_nanos(grant.timestamp_nanos)
        .with_use_stable_row_ids(true)
        .with_activate_non_reusable_field_ids(original.manifest.uses_non_reusable_field_ids())
        .with_disable_transaction_file(false);
    let (rebuilt, _) = transaction.build_manifest(Some(&original.manifest), indices, &transaction_file, &config)?;
    if rebuilt.fragments != manifest.fragments || rebuilt.schema.fields != manifest.schema.fields
        || rebuilt.schema.metadata != manifest.schema.metadata || rebuilt.config != manifest.config
        || rebuilt.table_metadata != manifest.table_metadata || rebuilt.next_row_id != manifest.next_row_id
        || rebuilt.max_fragment_id != manifest.max_fragment_id || rebuilt.data_storage_format != manifest.data_storage_format
        || rebuilt.writer_feature_flags != manifest.writer_feature_flags
        || rebuilt.reader_feature_flags != manifest.reader_feature_flags {
        return Err(invalid("Observed realtime base differs from its rebuilt official transaction"));
    }
    let data_path = Path::from_iter(root.parts().chain(Path::parse(&relative)?.parts()));
    let data = outputs.get(&data_path).filter(|entry| !entry.metadata)
        .ok_or_else(|| invalid("Realtime merge lacks its exact data receipt"))?;
    if data.object.size() != size || size > grant.data_bytes
        || relative != format!("data/{}", leaf(&manifest.fragments[0].files[0].path)?)
        || super::super::ordinary_compaction::exact_digest(&data.object).await? != data.content_sha256 {
        return Err(invalid("Original realtime merged file differs from its observation"));
    }
    let location = ManifestLocation { version: 3, path: manifest_path, size: Some(candidate.object.size()),
        naming_scheme: ManifestNamingScheme::V2, e_tag: None, identity: Some(grant.intent.clone()), last_modified: None };
    let exact = Arc::new(ExactReadOnlyStore::with_inventory(
        outputs.into_iter().map(|(path, receipt)| (path, receipt.object)).collect(), grant.observation_bytes)?);
    let sdk = Arc::new(scoped_lance_store(exact));
    let indices = read_manifest_indexes(&sdk, &location, &manifest).await?;
    verify_marker(&indices, &read.directory, &original.marker)?;
    let resolver = Arc::new(CatalogReadResolver::new(root.clone(), location));
    let dataset = DatasetBuilder::load_by_uri(Arc::new(Session::new(0, grant.metadata_bytes as usize,
        Arc::new(ObjectStoreRegistry::empty()))), Some(manifest), Some(FileReaderOptions::default()),
        BASE_URI.to_owned(), Some(3), sdk, root.clone(), resolver, None, None).await?;
    if dataset.count_rows(None).await? != rows {
        return Err(invalid("Observed realtime base has an unexpected row count"));
    }
    let mut positions = event_positions(&expected, read.decoded_bytes, read.shard)?;
    let remaining = read.decoded_bytes.checked_sub(expected.get_array_memory_size())
        .filter(|limit| *limit > 0).ok_or_else(|| invalid("Realtime merge has no decoded page grant"))?;
    for start in (0..rows).step_by(PAGE_ROWS) {
        let ids = (start as u64..rows.min(start + PAGE_ROWS) as u64).collect::<Vec<_>>();
        let actual = dataset.take(&ids, dataset.schema().clone()).await?;
        for (key, row) in event_positions(&actual, remaining, read.shard)? {
            let original_row = positions.remove(key)
                .ok_or_else(|| invalid("Realtime base repeated or introduced an event"))?;
            compare_row(&expected, original_row, &actual, row)?;
        }
    }
    if !positions.is_empty() { return Err(invalid("Realtime base omitted an original event")); }
    Ok(())
}

impl SnapshotReadSession {
    pub(crate) async fn prepare_realtime_event_merge(&self, task: &Arc<JoinedReadTask>,
        physical: HashMap<Path, RetainedEventObject>, read: &RetainedEventReadGrant,
        expected: RecordBatch, spill: &FsPath, grant: &MergeGrant) -> Result<EventMergeCandidate> {
        // An ordinary mutation cannot admit any index. This path instead
        // requires exactly the original MemWAL index in open_history.
        require_single_base(&self.manifest)?;
        self.membership.require_path(self.objects.root(None)?, self.manifest_object.location())?;
        if grant.metadata_bytes > self.metadata_budget {
            return Err(invalid("Realtime merge metadata exceeds its original task"));
        }
        let (location, physical) = self.retained_event_inventory(task, physical, read)?;
        let candidate = prepare(self.objects.root(None)?, &location, physical, read,
            expected, spill, grant).await?;
        task.require_active()?;
        Ok(candidate)
    }

    pub(crate) async fn observe_realtime_event_merge(&self, task: &Arc<JoinedReadTask>,
        physical: HashMap<Path, RetainedEventObject>, read: &RetainedEventReadGrant,
        expected: RecordBatch, grant: &MergeGrant, outputs: HashMap<Path, RetainedEventObject>) -> Result<()> {
        if grant.metadata_bytes > self.metadata_budget {
            return Err(invalid("Realtime merge observation exceeds its original task"));
        }
        require_joined_read_sources(task, &self.manifest_object,
            outputs.values().map(|item| &item.object))?;
        let (location, physical) = self.retained_event_inventory(task, physical, read)?;
        observe(self.objects.root(None)?, &location, physical, read, expected, grant, outputs).await?;
        task.require_active()?;
        Ok(())
    }
}

#[cfg(test)]
pub(super) async fn qualify_candidate(root: &Path, location: &ManifestLocation,
    physical: HashMap<Path, RetainedEventObject>, read: &RetainedEventReadGrant,
    expected: RecordBatch) -> Result<()> {
    let spill = std::env::temp_dir();
    let grant = MergeGrant { transaction_uuid: Uuid::new_v4(), intent: "c".repeat(64),
        timestamp_nanos: 1_700_000_000_000_000_000, metadata_bytes: 4 << 20, data_bytes: 8 << 20,
        observation_bytes: 8 << 20 };
    assert!(prepare(root, location, physical.clone(), read, expected.slice(0, expected.num_rows()-1),
        &spill, &grant).await.is_err());
    let partial = RetainedEventReadGrant {
        directory: read.directory.clone(), shard: read.shard, shard_version: read.shard_version,
        writer_epoch: read.writer_epoch, read_bytes: read.read_bytes, decoded_bytes: read.decoded_bytes,
        extent: OriginalFragmentExtent { rows: read.extent.rows - 1, ..read.extent },
    };
    let rejected = prepare(root, location, physical.clone(), &partial,
        expected.slice(0, partial.extent.rows), &spill, &grant).await;
    assert!(matches!(rejected, Err(error) if error.to_string().contains("cover the complete first generation")));
    let too_small = MergeGrant { data_bytes: 1, ..grant.clone() };
    assert!(prepare(root, location, physical.clone(), read, expected.clone(),
        &spill, &too_small).await.is_err());
    let stage = prepare(root, location, physical.clone(), read, expected.clone(), &spill, &grant).await?;
    assert_eq!(stage.frozen.version, 3);
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let manifest_path = root.clone().join("_pangrova").join("prepared").join(format!("{}.manifest", grant.intent));
    let transaction_path = root.clone().join("_transactions").join(stage.frozen.transaction_file.as_str());
    let data_path = Path::from_iter(root.parts().chain(Path::parse(&stage.relative)?.parts()));
    store.put(&manifest_path, stage.frozen.manifest_bytes.clone().into()).await?;
    store.put(&transaction_path, stage.frozen.transaction_bytes.clone().into()).await?;
    let bytes = stage.owner.get(stage.data.location()).await?.bytes().await?;
    store.put(&data_path, bytes.into()).await?;
    let mut roster = HashMap::new();
    let manifest_sha256 = fixture_add(&store, &mut roster, &manifest_path, true).await?;
    let transaction_sha256 = fixture_add(&store, &mut roster, &transaction_path, true).await?;
    let data_sha256 = fixture_add(&store, &mut roster, &data_path, false).await?;
    assert_eq!(manifest_sha256, stage.frozen.candidate_manifest_sha256);
    assert_eq!(transaction_sha256, stage.frozen.transaction_sha256);
    assert_eq!(data_sha256, stage.data_sha256);
    let held = stage.data.clone();
    assert!(stage.retire().is_err());
    drop(held);
    stage.retire()?;
    drop(stage);
    let mut changed = roster.clone();
    changed.get_mut(&manifest_path).unwrap().content_sha256[0] ^= 1;
    assert!(observe(root, location, physical.clone(), read, expected.clone(), &grant, changed).await.is_err());
    let mut changed = roster.clone();
    changed.get_mut(&data_path).unwrap().content_sha256[0] ^= 1;
    assert!(observe(root, location, physical.clone(), read, expected.clone(), &grant, changed).await.is_err());
    let mut changed = roster.clone();
    changed.get_mut(&transaction_path).unwrap().content_sha256[0] ^= 1;
    assert!(observe(root, location, physical.clone(), read, expected.clone(), &grant, changed).await.is_err());
    let wrong_time = MergeGrant { timestamp_nanos: grant.timestamp_nanos + 1, ..grant.clone() };
    assert!(observe(root, location, physical.clone(), read, expected.clone(), &wrong_time, roster.clone()).await.is_err());
    let starved = MergeGrant { observation_bytes: 1, ..grant.clone() };
    assert!(observe(root, location, physical.clone(), read, expected.clone(), &starved, roster.clone()).await.is_err());
    observe(root, location, physical.clone(), read, expected.clone(), &grant, roster.clone()).await?;
    let current = ManifestLocation { version: 3, path: manifest_path.clone(),
        size: Some(roster[&manifest_path].object.size()), naming_scheme: ManifestNamingScheme::V2,
        e_tag: None, identity: Some(grant.intent.clone()), last_modified: None };
    let base_transactions = root.clone().join("_transactions");
    for (path, receipt) in physical {
        if path != location.path && path.prefix_match(&base_transactions).is_none() {
            roster.insert(path, receipt);
        }
    }
    let mut missing = roster.clone();
    missing.remove(&data_path);
    assert!(open_history(root, &current, missing, read, grant.metadata_bytes).await.is_err());
    let mut missing = roster.clone();
    missing.remove(&transaction_path);
    assert!(open_history(root, &current, missing, read, grant.metadata_bytes).await.is_err());
    let result = stream_history(root, &current, roster, read, grant.metadata_bytes, expected.clone(),
        &mut |_| Ok(())).await?;
    assert_eq!(result.base_version, 3);
    assert_eq!(result.matched_rows, expected.num_rows());
    Ok(())
}
