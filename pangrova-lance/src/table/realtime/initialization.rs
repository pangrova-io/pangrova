//! Official empty event-table v1 and store initialization over the accepted v1.
//! The SDK's builder runs in one bounded private metadata stage; only the
//! original catalog owner may publish the resulting deterministic two objects.
use super::*;
use async_trait::async_trait;
use lance::{
    dataset::{builder::DatasetBuilder, mem_wal::DatasetMemWalExt},
    session::Session,
};
use lance_file::reader::FileReaderOptions;
use lance_io::object_store::{ObjectStore as LanceStore, ObjectStoreRegistry};
use lance_table::{
    format::{pb, IndexMetadata, ManifestBuildConfig},
    io::{
        commit::{CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
            write_manifest_file_to_path},
        manifest::read_manifest_indexes,
    },
    transaction::{Operation, Transaction, TransactionBuilder, validate_operation},
};
use object_store::{ObjectStoreExt, PutPayload};
use prost::Message;
use std::path::Path as FsPath;
use uuid::Uuid;

use crate::{
    read::managed::CatalogReadResolver,
    write::snapshot_change::{build_initial_snapshot, FrozenSnapshotCandidate, PreparedSnapshotChange},
    write::private_generated_stage::GeneratedStageStore,
    realtime::event_memwal::{event_table_schema, require_event_lance_schema},
    storage::sdk::scoped_lance_store,
};

const SYSTEM_INDEX: &str = "__lance_mem_wal";
const INITIALIZATION_BUDGET: u64 = 8 * 1024 * 1024;

/// Produce the exact empty parent consumed by the MemWAL initializer. The
/// physical fingerprint excludes field metadata, including the primary key,
/// so check the caller's normalized schema before building the transaction.
pub(crate) async fn prepare_empty_event_table(
    schema: &Schema,
    schema_sha256: [u8; 32],
    intent_sha256: [u8; 32],
    timestamp_millis: u64,
    transaction_uuid: Uuid,
    metadata_budget: u64,
) -> Result<FrozenSnapshotCandidate> {
    if !(1..=INITIALIZATION_BUDGET).contains(&metadata_budget)
        || !(1..=i64::MAX as u64 / 1_000_000).contains(&timestamp_millis)
        || transaction_uuid.is_nil() || intent_sha256 == [0; 32]
    {
        return Err(invalid("Empty event table requires its original intent, UUID, timestamp and byte grant"));
    }
    if event_table_schema(schema)? != *schema
        || crate::schema::physical_schema_identity::try_fingerprint(schema)? != schema_sha256
    {
        return Err(invalid("Empty event table differs from the normalized event schema or its physical digest"));
    }
    let (transaction, transaction_bytes, manifest) = build_initial_snapshot(
        lance_core::datatypes::Schema::try_from(schema)?, vec![], 0,
        lance_file::version::ConcreteFileVersion::V2_0,
        &crate::write::write_identity::hex_digest(&intent_sha256), transaction_uuid,
        u128::from(timestamp_millis) * 1_000_000, metadata_budget,
    )?;
    require_original(&manifest)?;
    PreparedSnapshotChange {
        source_manifest_sha256: [0; 32],
        transaction,
        transaction_bytes,
        manifest,
        #[cfg(feature = "qualification")]
        files: Vec::new(),
    }.freeze_in_memory(metadata_budget).await
}

/// The actual official builder is allowed only one local empty metadata commit.
/// The stage store enforces exclusive create and the original byte/object grant.
#[derive(Debug)]
struct PrivateEventCommit;

#[async_trait]
impl CommitHandler for PrivateEventCommit {
    async fn commit(&self, manifest: &mut Manifest, indices: Option<Vec<IndexMetadata>>,
        base: &Path, store: &LanceStore, writer: ManifestWriter, naming: ManifestNamingScheme,
        transaction: Option<lance_table::format::Transaction>) -> std::result::Result<ManifestLocation, CommitError> {
        if manifest.version != 2 || !manifest.fragments.is_empty()
            || indices.as_ref().is_none_or(|values| values.len() != 1
                || values[0].name != SYSTEM_INDEX)
            || transaction.as_ref().is_none_or(|value| value.as_pb().read_version != 1) {
            return Err(CommitError::CommitConflict);
        }
        require_event_lance_schema(&manifest.schema)
            .map_err(|error| CommitError::OtherError(error.into()))?;
        let path = naming.manifest_path(base, 2);
        writer(store, manifest, indices, &path, transaction).await
            .map_err(|error| CommitError::OtherError(error.into()))?;
        let size = store.inner.head(&path).await
            .map_err(|error| CommitError::OtherError(error.into()))?.size;
        // No provider mutation took place: the caller supplied the bounded private stage.
        Ok(ManifestLocation { version: 2, path, size: Some(size),
            naming_scheme: naming, e_tag: None, identity: manifest.tag.clone(), last_modified: None })
    }
}

pub(crate) struct EventInitializationGrant {
    pub(crate) transaction_uuid: Uuid,
    pub(crate) intent: String,
    pub(crate) timestamp_nanos: u128,
    pub(crate) metadata_bytes: u64,
    pub(crate) stage_bytes: u64,
}

pub(crate) struct EventInitializationCandidate {
    pub(crate) frozen: FrozenSnapshotCandidate,
    pub(crate) directory: String,
}

fn require_original(manifest: &Manifest) -> Result<()> {
    require_event_lance_schema(&manifest.schema)?;
    if manifest.version != 1 || !manifest.fragments.is_empty() || !manifest.uses_stable_row_ids()
        || manifest.index_section.is_some() || manifest.branch.is_some()
        || !manifest.base_paths.is_empty() || manifest.has_managed_blobs() {
        return Err(invalid("Realtime initialization requires its original empty v1"));
    }
    Ok(())
}

fn require_preserved(original: &Manifest, candidate: &Manifest) -> Result<()> {
    require_event_lance_schema(&candidate.schema)?;
    if candidate.version != 2 || !candidate.fragments.is_empty()
        || candidate.schema.fields != original.schema.fields || candidate.schema.metadata != original.schema.metadata
        || candidate.next_row_id != original.next_row_id || candidate.max_fragment_id != original.max_fragment_id
        || candidate.max_allocated_field_id != original.max_allocated_field_id
        || candidate.reader_feature_flags != original.reader_feature_flags
        || candidate.branch != original.branch || candidate.base_paths != original.base_paths
        || candidate.config != original.config || candidate.table_metadata != original.table_metadata
        || candidate.data_storage_format != original.data_storage_format
        || candidate.clustering != original.clustering || candidate.max_clustering_id != original.max_clustering_id {
        return Err(invalid("Official MemWAL initialization changed the original empty table"));
    }
    Ok(())
}

fn official_index(transaction: &Transaction) -> Result<&IndexMetadata> {
    match &transaction.operation {
        Operation::CreateIndex { new_indices, removed_indices }
            if new_indices.len() == 1 && removed_indices.is_empty()
                && new_indices[0].name == SYSTEM_INDEX
                && new_indices[0].fields.is_empty() => Ok(&new_indices[0]),
        _ => Err(invalid("Official MemWAL initialization did not create exactly one system index")),
    }
}

fn check_grant(grant: &EventInitializationGrant) -> Result<()> {
    if grant.transaction_uuid.is_nil() || grant.intent.len() != 64
        || !grant.intent.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        || grant.timestamp_nanos == 0 || grant.metadata_bytes == 0
        || grant.metadata_bytes > INITIALIZATION_BUDGET || grant.stage_bytes < grant.metadata_bytes
        || grant.stage_bytes > INITIALIZATION_BUDGET {
        return Err(invalid("Realtime initialization requires its original bounded metadata grant"));
    }
    Ok(())
}

impl SnapshotReadSession {
    pub(crate) async fn prepare_realtime_event_initialization(
        &self, base_transaction: &ExactObject, base_transaction_sha256: [u8; 32],
        spill_parent: &FsPath, grant: &EventInitializationGrant,
    ) -> Result<EventInitializationCandidate> {
        check_grant(grant)?;
        self.require_complete_mutation_scope()?;
        require_original(&self.manifest)?;
        let base_path = self.manifest.transaction_file.as_ref()
            .ok_or_else(|| invalid("Realtime CREATE has no original transaction sidecar"))?;
        let original_root = self.objects.base_roots.get(&None)
            .ok_or_else(|| invalid("Realtime CREATE has no original dataset root"))?;
        let expected_transaction = original_root.clone().join("_transactions").join(base_path.as_str());
        if base_transaction.location() != &expected_transaction {
            return Err(invalid("Realtime CREATE transaction differs from the accepted original"));
        }
        let input_bytes = self.manifest_object.size().checked_add(base_transaction.size())
            .filter(|size| *size < grant.stage_bytes)
            .ok_or_else(|| invalid("Realtime initialization original metadata exceeds its stage grant"))?;
        let (original_manifest, original_transaction) = super::transaction_observe::reopen_exact_transaction_artifacts(
            &self.manifest_object, self.manifest_sha256, base_transaction, base_transaction_sha256,
            grant.stage_bytes).await?;
        require_original(&original_manifest)?;
        if original_transaction.read_version != 0
            || original_manifest.tag != self.manifest.tag
            || original_manifest.transaction_file != self.manifest.transaction_file {
            return Err(invalid("Realtime CREATE lacks its exact original SDK sidecar"));
        }
        let manifest_bytes = super::transaction_observe::read_exact_bytes(
            &self.manifest_object, grant.stage_bytes, self.manifest_sha256).await?;
        let transaction_bytes = super::transaction_observe::read_exact_bytes(
            base_transaction, grant.stage_bytes, base_transaction_sha256).await?;
        let stage = GeneratedStageStore::new_realtime_initialization(spill_parent, grant.stage_bytes)
            .map_err(invalid)?;
        let result = async {
            let root = stage.root().clone();
            let naming = ManifestNamingScheme::V2;
            let original_path = naming.manifest_path(&root, 1);
            stage.put(&original_path, PutPayload::from(bytes::Bytes::from(manifest_bytes))).await?;
            let original_transaction_path = root.clone().join("_transactions").join(base_path.as_str());
            stage.put(&original_transaction_path, PutPayload::from(bytes::Bytes::from(transaction_bytes))).await?;
            let sdk = Arc::new(scoped_lance_store(stage.clone()));
            let session = Arc::new(Session::new(0, grant.metadata_bytes as usize,
                Arc::new(ObjectStoreRegistry::empty())));
            let mut dataset = DatasetBuilder::load_by_uri(session, Some(self.manifest.clone()),
                Some(FileReaderOptions::default()), "pangrova-event-init://private/".to_owned(),
                Some(1), sdk.clone(), root.clone(), Arc::new(PrivateEventCommit), None, None).await?;
            require_original(dataset.manifest())?;
            if dataset.mem_wal_index_details().await?.is_some() {
                return Err(invalid("Original empty event table already has a MemWAL index"));
            }
            // This is the official SDK's initialization builder, not a recreated index format.
            dataset.initialize_mem_wal().execute().await?;
            require_preserved(&self.manifest, dataset.manifest())?;
            let details = dataset.mem_wal_index_details().await?
                .ok_or_else(|| invalid("Official MemWAL initialization produced no actual index"))?;
            if details.dir_id.trim().is_empty() || !details.sharding_specs.is_empty() {
                return Err(invalid("Official MemWAL is not the required partition-local store"));
            }
            let original_transaction = dataset.read_transaction().await?
                .ok_or_else(|| invalid("Official MemWAL initialization produced no SDK transaction"))?;
            let index = official_index(&original_transaction)?.clone();
            let writer_flags = dataset.manifest().writer_feature_flags;
            let new_transaction_path = root.clone().join("_transactions").join(
                dataset.manifest().transaction_file.as_deref()
                    .ok_or_else(|| invalid("Official MemWAL initialization lacks its joined transaction"))?);
            drop(dataset);
            drop(sdk);
            let locations = stage.seal_realtime_initialization()?;
            let expected = [original_path, original_transaction_path, naming.manifest_path(&root, 2),
                new_transaction_path];
            if locations.len() != expected.len() || expected.iter().any(|path| !locations.contains_key(path)) {
                return Err(invalid("Official initialization stage differs from its two original metadata pairs"));
            }
            locations.values().try_fold(0u64, |sum, size| sum.checked_add(*size))
                .filter(|total| *total > input_bytes && *total <= grant.stage_bytes)
                .ok_or_else(|| invalid("Official initialization stage differs from its joined metadata grant"))?;
            let frozen = freeze_candidate(&self.manifest, self.manifest_sha256, index, writer_flags, grant).await?;
            Ok(EventInitializationCandidate { frozen, directory: details.dir_id })
        }.await;
        // The local metadata stage is never a provider publication and must
        // actually retire before the original invocation can return success.
        let retired = stage.retire().map_err(invalid);
        match (result, retired) {
            (Ok(candidate), Ok(())) => Ok(candidate),
            (Err(error), _) | (Ok(_), Err(error)) => Err(error),
        }
    }
}

/// Read-only, independent SDK reopen of the exact provider-version candidate and
/// its transaction. No stage, new object or current-version enumeration is used.
pub(crate) async fn observe_initialization(original: &SnapshotReadSession,
    candidate_object: &ExactObject, candidate_sha256: [u8; 32], transaction: &ExactObject,
    transaction_sha256: [u8; 32], expected_directory: &str, grant: &EventInitializationGrant,
) -> Result<String> {
    check_grant(grant)?;
    original.require_complete_mutation_scope()?;
    require_original(&original.manifest)?;
    if expected_directory.trim().is_empty() {
        return Err(invalid("Original joined MemWAL directory is absent"));
    }
    let (candidate, original_transaction) = super::transaction_observe::reopen_exact_transaction_artifacts(
        candidate_object, candidate_sha256, transaction, transaction_sha256, grant.metadata_bytes).await?;
    require_preserved(&original.manifest, &candidate)?;
    let transaction_uuid = grant.transaction_uuid.hyphenated().to_string();
    let transaction_name = format!("1-{transaction_uuid}.txn");
    let root = original.objects.base_roots.get(&None)
        .ok_or_else(|| invalid("Realtime event source root is absent"))?.clone();
    let candidate_path = root.clone().join("_pangrova").join("prepared")
        .join(format!("{}.manifest", grant.intent));
    if candidate_object.location() != &candidate_path
        || candidate.tag.as_deref() != Some(grant.intent.as_str())
        || candidate.timestamp_nanos != grant.timestamp_nanos
        || candidate.transaction_file.as_ref() != Some(&transaction_name)
        || original_transaction.uuid != transaction_uuid || original_transaction.read_version != 1
        || transaction.location() != &root.clone().join("_transactions").join(transaction_name.as_str()) {
        return Err(invalid("Independent event initialization differs from its original intent"));
    }
    let index = official_index(&original_transaction)?;
    let exact = Arc::new(ExactReadOnlyStore::new(candidate_object.clone(), grant.metadata_bytes));
    let sdk = Arc::new(scoped_lance_store(exact));
    let location = ManifestLocation { version: 2, path: candidate_object.location().clone(),
        size: Some(candidate_object.size()), naming_scheme: ManifestNamingScheme::V2,
        e_tag: None, identity: candidate.tag.clone(), last_modified: None };
    let indices = read_manifest_indexes(&sdk, &location, &candidate).await?;
    if indices.as_slice() != [index.clone()] {
        return Err(invalid("Independent SDK event index differs from the original transaction"));
    }
    let resolver = Arc::new(CatalogReadResolver::new(root.clone(), location));
    let session = Arc::new(Session::new(0, grant.metadata_bytes as usize,
        Arc::new(ObjectStoreRegistry::empty())));
    let reopened = DatasetBuilder::load_by_uri(session, Some(candidate),
        Some(FileReaderOptions::default()), "pangrova-exact-event-init://selected/".to_owned(),
        Some(2), sdk, root, resolver, None, None).await?;
    require_event_lance_schema(reopened.schema())?;
    let details = reopened.mem_wal_index_details().await?
        .ok_or_else(|| invalid("Independently reopened candidate has no official MemWAL"))?;
    if details.dir_id != expected_directory || !details.sharding_specs.is_empty() {
        return Err(invalid("Independent official MemWAL directory differs from the joined preparation"));
    }
    Ok(details.dir_id)
}

async fn freeze_candidate(original: &Manifest, original_sha256: [u8; 32], index: IndexMetadata,
    writer_flags: u64, grant: &EventInitializationGrant) -> Result<FrozenSnapshotCandidate> {
    let operation = Operation::CreateIndex { new_indices: vec![index.clone()], removed_indices: vec![] };
    validate_operation(Some(original), &operation)?;
    let transaction_uuid = grant.transaction_uuid.hyphenated().to_string();
    let transaction_file = format!("1-{transaction_uuid}.txn");
    let transaction = TransactionBuilder::new(1, operation)
        .uuid(transaction_uuid.clone()).tag(Some(grant.intent.clone())).build();
    let config = ManifestBuildConfig::new().with_timestamp_nanos(grant.timestamp_nanos)
        .with_use_stable_row_ids(true)
        .with_activate_non_reusable_field_ids(original.uses_non_reusable_field_ids())
        .with_disable_transaction_file(false);
    let (mut candidate, indices) = transaction.build_manifest(Some(original), vec![], &transaction_file, &config)?;
    require_preserved(original, &candidate)?;
    if indices.as_slice() != [index.clone()] || candidate.writer_feature_flags != writer_flags
        || candidate.tag.as_deref() != Some(&grant.intent) || candidate.timestamp_nanos != grant.timestamp_nanos
        || candidate.transaction_file.as_ref() != Some(&transaction_file) {
        return Err(invalid("Official MemWAL candidate differs from its original initialization"));
    }
    let transaction_bytes = pb::Transaction::try_from(&transaction)?.encode_to_vec();
    let remaining = grant.metadata_bytes.checked_sub(transaction_bytes.len() as u64)
        .filter(|bytes| *bytes > 0).ok_or_else(|| invalid("Realtime candidate metadata exceeds its grant"))?;
    let path = Path::from("realtime-initialization.manifest");
    let store = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(path.clone(), remaining));
    let sdk = crate::storage::sdk::scoped_lance_store(store.clone());
    let written = write_manifest_file_to_path(&sdk, &mut candidate, Some(indices), &path,
        Some(lance_table::format::Transaction::try_from(&transaction)?)).await?;
    let size = store.head(&path).await?.size;
    if size == 0 || size > remaining || size != written.size as u64 {
        return Err(invalid("Official realtime candidate differs from its closed metadata extent"));
    }
    let reopened = read_manifest(&sdk, &path, Some(size)).await?;
    require_preserved(original, &reopened)?;
    let location = ManifestLocation { version: 2, path: path.clone(), size: Some(size),
        naming_scheme: ManifestNamingScheme::V2, e_tag: None, identity: Some(grant.intent.clone()),
        last_modified: None };
    let reopened_indices = read_manifest_indexes(&sdk, &location, &reopened).await?;
    // Lance persists index creation time at millisecond resolution.
    // Compare all persisted fields using the SDK's protobuf representation.
    let same_index = matches!(reopened_indices.as_slice(), [only]
        if pb::IndexMetadata::from(only) == pb::IndexMetadata::from(&index));
    if !same_index || reopened.writer_feature_flags != writer_flags
        || reopened.tag != candidate.tag || reopened.transaction_file != candidate.transaction_file
        || reopened.timestamp_nanos != candidate.timestamp_nanos {
        return Err(invalid("Official MemWAL metadata reopen differs from its actual initialized index"));
    }
    let bytes = store.get(&path).await?.bytes().await?;
    if bytes.len() as u64 != size { return Err(invalid("Realtime manifest readback extent differs")); }
    Ok(FrozenSnapshotCandidate {
        source_manifest_sha256: original_sha256, candidate_manifest_sha256: Sha256::digest(&bytes).into(),
        transaction_sha256: Sha256::digest(&transaction_bytes).into(), version: 2,
        publication_intent_id: grant.intent.clone(), transaction_uuid, transaction_file,
        transaction_bytes, manifest_bytes: bytes.to_vec(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{memory::InMemory, ObjectStore, ObjectStoreExt};

    async fn exact(store: &Arc<dyn ObjectStore>, path: &Path) -> ExactObject {
        let metadata = crate::table::control_metadata::observe(store.as_ref(), path, None).await.unwrap();
        ExactObject::new(store.clone(), metadata, METADATA_BUDGET as usize).unwrap()
    }

    #[test]
    fn official_empty_v1_initialization_freezes_and_independently_reopens_v2() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let root = Path::from("original-empty-event");
            let original_id = "a".repeat(64);
            let schema = arrow_schema::Schema::new(crate::realtime::event_memwal::event_fields().into_iter()
                .map(|(name, kind, _)| arrow_schema::Field::new(name, kind, true)).collect::<Vec<_>>());
            let schema = crate::realtime::event_memwal::event_table_schema(&schema).unwrap();
            let fence = crate::schema::physical_schema_identity::try_fingerprint(&schema).unwrap();
            let schema = lance_core::datatypes::Schema::try_from(&schema).unwrap();
            let original_transaction = Uuid::new_v4();
            let (transaction, transaction_bytes, mut manifest) = crate::write::snapshot_change::build_initial_snapshot(
                schema, vec![], 0, lance_file::version::ConcreteFileVersion::V2_0,
                &original_id, original_transaction, 1_800_000_000_000_000_000, METADATA_BUDGET).unwrap();
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let sdk = crate::storage::sdk::scoped_lance_store(store.clone());
            let path = root.clone().join("_pangrova").join("prepared")
                .join(format!("{original_id}.manifest"));
            let sidecar = root.clone().join("_transactions")
                .join(manifest.transaction_file.as_deref().unwrap());
            store.put(&sidecar, PutPayload::from(bytes::Bytes::from(transaction_bytes.clone()))).await.unwrap();
            write_manifest_file_to_path(&sdk, &mut manifest, None, &path,
                Some(lance_table::format::Transaction::try_from(&transaction).unwrap())).await.unwrap();
            let original_bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            let original_sha256: [u8; 32] = Sha256::digest(&original_bytes).into();
            let session = SnapshotReadSession::open(SnapshotReadInput {
                membership: ReadMembership::CatalogV1 { id: original_id, schema_sha256: fence },
                version: 1, manifest_sha256: original_sha256, manifest: exact(&store, &path).await,
                dataset_root: root.clone(), bases: HashMap::new(), objects: HashMap::new(),
            }, 1, METADATA_BUDGET, 1024 * 1024).await.unwrap();
            let grant = EventInitializationGrant {
                transaction_uuid: Uuid::new_v4(), intent: "b".repeat(64),
                timestamp_nanos: 1_800_000_000_000_000_001,
                metadata_bytes: INITIALIZATION_BUDGET, stage_bytes: INITIALIZATION_BUDGET,
            };
            let candidate = session.prepare_realtime_event_initialization(&exact(&store, &sidecar).await,
                Sha256::digest(&transaction_bytes).into(), &std::env::temp_dir(), &grant).await.unwrap();
            assert_eq!(candidate.frozen.version, 2);
            let output_manifest = root.clone().join("_pangrova").join("prepared")
                .join(format!("{}.manifest", grant.intent));
            let output_transaction = root.clone().join("_transactions").join(candidate.frozen.transaction_file.as_str());
            store.put(&output_transaction, PutPayload::from(bytes::Bytes::from(
                candidate.frozen.transaction_bytes.clone()))).await.unwrap();
            store.put(&output_manifest, PutPayload::from(bytes::Bytes::from(
                candidate.frozen.manifest_bytes.clone()))).await.unwrap();
            let directory = observe_initialization(&session, &exact(&store, &output_manifest).await,
                candidate.frozen.candidate_manifest_sha256, &exact(&store, &output_transaction).await,
                candidate.frozen.transaction_sha256, &candidate.directory, &grant).await.unwrap();
            assert_eq!(directory, candidate.directory);
            assert!(!directory.is_empty());
        });
    }
}
