//! Ordinary Dataset CREATE/OVERWRITE staging against the pinned official Lance SDK.
//! The caller owns the original allocated output root and any storage write.
//! This module returns SDK candidate metadata, never a catalog publication.
use std::{collections::HashSet, path::Path as FsPath};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use lance_core::{datatypes::Schema, Error, Result};
use lance_file::{version::ConcreteFileVersion, writer::FileWriteSummary};
use lance_table::{
    format::{pb, DataStorageFormat, Fragment, Manifest, ManifestBuildConfig},
    transaction::{
        canonicalize_non_reusable_field_ids, validate_operation, Operation, Transaction,
        TransactionBuilder,
    },
};
use object_store::path::Path;
use prost::Message;
use uuid::Uuid;

use crate::{
    exact_object::ExactObject,
    modern_staged_writer::{ModernStagedWriter, VerifiedStagedFile, MAX_ORDINARY_STAGED_FILES},
};

pub(crate) struct PreparedInitialSnapshot {
    pub(crate) transaction: Transaction,
    pub(crate) transaction_bytes: Vec<u8>,
    pub(crate) manifest: Manifest,
    pub(crate) files: Vec<VerifiedStagedFile>,
}

/// One ordinary bounded, allocated file (possibly an empty stage). Initial
/// creation has no source; replacement is tied to the exact accepted source
/// version and digest, not a latest lookup or a fabricated parent.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DatasetOrigin {
    Initial,
    Replacement { version: u64, manifest_sha256: [u8; 32] },
}

pub(crate) struct DatasetOverwriteStage {
    origin: DatasetOrigin,
    schema: Schema,
    root: Path,
    writer: ModernStagedWriter,
}

/// Private metadata produced only after successful SDK finish and exact
/// output readback. It owns no local spill or Arrow payload.
pub(crate) struct CompletedOverwriteFile {
    origin: DatasetOrigin,
    schema: Schema,
    root: Path,
    output: Option<VerifiedStagedFile>,
}

impl DatasetOverwriteStage {
    pub(crate) fn open_initial(
        root: Path,
        parent: &FsPath,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        arrow_schema: SchemaRef,
    ) -> Result<Self> {
        crate::blob_contract::require_managed_dataset_schema(arrow_schema.as_ref())
            .map_err(Error::invalid_input)?;
        let mut schema = Schema::try_from(arrow_schema.as_ref())?;
        // New datasets use the SDK's own non-reusable field-ID allocation.
        schema.try_assign_new_table_field_ids()?;
        Self::open_with_schema(
            DatasetOrigin::Initial, root, parent, spill_bytes, writer_cache_bytes, schema,
        )
    }

    /// The caller is the existing exact accepted SnapshotReadSession. The
    /// SDK allocates replacement field IDs above the original durable high
    /// water mark before any file is encoded.
    pub(crate) fn open_replacement(
        original: &Manifest,
        source_manifest_sha256: [u8; 32],
        root: Path,
        parent: &FsPath,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        arrow_schema: SchemaRef,
    ) -> Result<Self> {
        require_replacement_base(original)?;
        crate::blob_contract::require_managed_dataset_schema(arrow_schema.as_ref())
            .map_err(Error::invalid_input)?;
        let mut schema = Schema::try_from(arrow_schema.as_ref())?;
        schema.try_reassign_field_ids(Some(original.max_field_id()))?;
        schema.validate()?;
        schema.verify_primary_key()?;
        Self::open_with_schema(
            DatasetOrigin::Replacement { version: original.version, manifest_sha256: source_manifest_sha256 },
            root, parent, spill_bytes, writer_cache_bytes, schema,
        )
    }

    fn open_with_schema(
        origin: DatasetOrigin,
        root: Path,
        parent: &FsPath,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        schema: Schema,
    ) -> Result<Self> {
        let writer = ModernStagedWriter::open_for_accepted_schema(
            parent, spill_bytes, writer_cache_bytes, ConcreteFileVersion::V2_2, &schema,
        )?;
        Ok(Self { origin, schema, root, writer })
    }

    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.writer.write(batch).await
    }

    pub(crate) async fn finish(&mut self) -> Result<Option<FileWriteSummary>> {
        self.writer.finish().await
    }

    pub(crate) fn transfer_into(
        &self,
        sink: &mut impl std::io::Write,
        scratch: &mut [u8],
    ) -> Result<()> {
        self.writer.closed_stage()?.transfer_into(sink, scratch).map_err(Error::invalid_input)
    }

    /// The nonempty output must be the caller's already allocated immutable
    /// receipt. The SDK builds the real initial manifest from the exact
    /// successful stage facts. No provider operation beyond the original
    /// readback is performed, and there is no CAS here.
    pub(crate) async fn prepare_initial(
        &mut self,
        output: Option<(&str, &ExactObject)>,
        intent_id: &str,
        transaction_id: Uuid,
        timestamp_nanos: u128,
        metadata_budget: u64,
    ) -> Result<PreparedInitialSnapshot> {
        let file = self.verified_file(output).await?;
        let prepared = Self::prepare_initial_many(
            &[file], intent_id, transaction_id, timestamp_nanos, metadata_budget,
        )?;
        self.writer.close_completed_stage()?;
        Ok(prepared)
    }

    /// After successful SDK finish and exact output verification, release the
    /// private spill before handing off metadata. A readback error leaves the
    /// sealed file available to the owner for retry.
    pub(crate) async fn complete_file(
        &mut self,
        output: Option<(&str, &ExactObject)>,
    ) -> Result<CompletedOverwriteFile> {
        let file = self.verified_file(output).await?;
        self.writer.close_completed_stage()?;
        Ok(file)
    }

    /// Assemble the official initial manifest from bounded, verified ordinary
    /// file descriptors in the caller's existing attempt order. No file
    /// payload, provider query or staging owner is retained in this operation.
    pub(crate) fn prepare_initial_many(
        stages: &[CompletedOverwriteFile],
        intent_id: &str,
        transaction_id: Uuid,
        timestamp_nanos: u128,
        metadata_budget: u64,
    ) -> Result<PreparedInitialSnapshot> {
        if transaction_id.is_nil() || timestamp_nanos == 0
            || intent_id.len() != 64
            || !intent_id.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(Error::invalid_input("Initial Dataset requires its durable intent"));
        }
        let verified = collect_completed(stages, DatasetOrigin::Initial, None)?;
        let format = ConcreteFileVersion::V2_2;
        let fragments = verified.fragments;
        let files = verified.files;
        let rows = verified.rows;
        let schema = verified.schema;
        let operation = Operation::Overwrite {
            fragments: fragments.clone(),
            schema: schema.clone(),
            config_upsert_values: None,
            initial_bases: None,
        };
        validate_operation(None, &operation)?;
        let uuid = transaction_id.hyphenated().to_string();
        let transaction = TransactionBuilder::new(0, operation)
            .uuid(uuid.clone()).tag(Some(intent_id.to_owned())).build();
        let transaction_file = format!("0-{uuid}.txn");
        let config = ManifestBuildConfig::new()
            .with_timestamp_nanos(timestamp_nanos)
            .with_use_stable_row_ids(true)
            .with_activate_non_reusable_field_ids(true)
            .with_storage_format(DataStorageFormat::new(format))
            .with_disable_transaction_file(false);
        let (manifest, indices) = transaction.build_manifest(None, vec![], &transaction_file, &config)?;
        if !indices.is_empty()
            || manifest.version != 1
            || !manifest.uses_stable_row_ids()
            || !manifest.uses_non_reusable_field_ids()
            || manifest.next_row_id != rows
            || manifest.schema.fields != schema.fields
            || manifest.schema.metadata != schema.metadata
            || manifest.data_storage_format.lance_file_format() != format
            || manifest.timestamp_nanos != timestamp_nanos
            || manifest.tag.as_deref() != Some(intent_id)
            || manifest.transaction_file.as_deref() != Some(transaction_file.as_str())
            || manifest.fragments.len() != fragments.len()
            || !manifest.fragments.iter().zip(&fragments).enumerate().all(|(index, (actual, staged))| {
                actual.id == index as u64 && actual.files == staged.files
                    && actual.physical_rows == staged.physical_rows
                    && actual.row_id_meta.is_some()
                    && actual.created_at_version_meta.is_some()
                    && actual.last_updated_at_version_meta.is_some()
                    && actual.deletion_file.is_none()
            })
        {
            return Err(Error::invalid_input("SDK initial candidate differs from the completed stage"));
        }
        let transaction_bytes = pb::Transaction::try_from(&transaction)?.encode_to_vec();
        if transaction_bytes.is_empty() || transaction_bytes.len() as u64 > metadata_budget {
            return Err(Error::invalid_input("Initial transaction exceeds its metadata budget"));
        }
        Ok(PreparedInitialSnapshot { transaction, transaction_bytes, manifest, files })
    }
    /// Prepare the private ordinary whole-Dataset replacement candidate from
    /// exact independently allocated outputs. The original accepted manifest
    /// and all of its historical objects remain unchanged; this is not CAS.
    pub(crate) fn prepare_replacement_many(
        original: &Manifest,
        source_manifest_sha256: [u8; 32],
        root: &Path,
        stages: &[CompletedOverwriteFile],
        intent_id: &str,
        transaction_id: Uuid,
        timestamp_nanos: u128,
        metadata_budget: u64,
    ) -> Result<crate::modern_snapshot_change::PreparedSnapshotChange> {
        require_replacement_base(original)?;
        let verified = collect_completed(stages, DatasetOrigin::Replacement {
            version: original.version, manifest_sha256: source_manifest_sha256,
        }, Some(root))?;
        let mark = verified.schema.max_field_id()
            .ok_or_else(|| Error::invalid_input("Replacement Dataset has no field IDs"))?;
        if verified.schema.fields_pre_order().any(|field| field.id <= original.max_field_id()) {
            return Err(Error::invalid_input("Replacement Dataset field IDs are not fresh"));
        }
        let names = verified.fragments.iter().map(|fragment| fragment.files[0].path.as_str())
            .collect::<HashSet<_>>();
        if original.fragments.iter().any(|fragment|
            fragment.files.iter().any(|file| names.contains(file.path.as_str())))
        {
            return Err(Error::invalid_input("Replacement Dataset reuses an inherited data file"));
        }

        let first_fragment_id = original.max_fragment_id.map_or(0, |id| u64::from(id) + 1);
        let last_fragment_id = if verified.fragments.is_empty() {
            original.max_fragment_id
        } else {
            Some(u32::try_from(first_fragment_id + verified.fragments.len() as u64 - 1)
                .map_err(|_| Error::invalid_input("Replacement Dataset exhausted fragment IDs"))?)
        };
        let next_row_id = original.next_row_id.checked_add(verified.rows)
            .ok_or_else(|| Error::invalid_input("Replacement Dataset exhausted stable row IDs"))?;
        let mut operation = Operation::Overwrite {
            fragments: verified.fragments.clone(),
            schema: verified.schema.clone(),
            config_upsert_values: None,
            initial_bases: None,
        };
        // Run the official commit-time field allocation against the same
        // exact parent. It must not change the already encoded field mapping.
        canonicalize_non_reusable_field_ids(Some(original), &mut operation, Some(&original.schema))?;
        let Operation::Overwrite { fragments, schema, .. } = &operation else {
            return Err(Error::invalid_input("SDK changed the replacement operation"));
        };
        if *fragments != verified.fragments
            || schema.fields != verified.schema.fields || schema.metadata != verified.schema.metadata
        {
            return Err(Error::invalid_input("SDK replacement allocation differs from the staged field IDs"));
        }
        let mut prepared = crate::modern_snapshot_change::build_ordinary_replacement(
            original, source_manifest_sha256, operation, mark, intent_id, transaction_id,
            timestamp_nanos, metadata_budget,
        )?;
        let manifest = &prepared.manifest;
        if manifest.schema.fields != verified.schema.fields
            || manifest.schema.metadata != verified.schema.metadata
            || manifest.next_row_id != next_row_id
            || manifest.max_fragment_id != last_fragment_id
            || manifest.fragments.len() != verified.fragments.len()
            || !manifest.fragments.iter().zip(&verified.fragments).enumerate().all(|(index, (actual, staged))| {
                actual.id == first_fragment_id + index as u64
                    && actual.files == staged.files
                    && actual.physical_rows == staged.physical_rows
                    && actual.row_id_meta.is_some()
                    && actual.created_at_version_meta.is_some()
                    && actual.last_updated_at_version_meta.is_some()
                    && actual.deletion_file.is_none()
            })
        {
            return Err(Error::invalid_input("SDK replacement candidate differs from the completed stage"));
        }
        prepared.files = verified.files;
        Ok(prepared)
    }

    async fn verified_file(
        &self,
        output: Option<(&str, &ExactObject)>,
    ) -> Result<CompletedOverwriteFile> {
        let output = match (self.writer.completed_facts()?, output) {
            (None, None) => None,
            (Some(facts), Some((allocated_name, object))) => Some(facts
                .verify_data_file(&self.schema, ConcreteFileVersion::V2_2, &self.root, allocated_name, object)
                .await?),
            _ => return Err(Error::invalid_input("Dataset stage and allocated output disagree")),
        };
        Ok(CompletedOverwriteFile {
            origin: self.origin,
            schema: self.schema.clone(),
            root: self.root.clone(),
            output,
        })
    }
}

struct CompletedDatasetOutput {
    schema: Schema,
    fragments: Vec<Fragment>,
    files: Vec<VerifiedStagedFile>,
    rows: u64,
}

fn collect_completed(
    stages: &[CompletedOverwriteFile],
    origin: DatasetOrigin,
    root: Option<&Path>,
) -> Result<CompletedDatasetOutput> {
    if stages.is_empty() || stages.len() > MAX_ORDINARY_STAGED_FILES {
        return Err(Error::invalid_input("Dataset requires its bounded completed stages"));
    }
    let first = &stages[0];
    let expected_root = root.unwrap_or(&first.root);
    let mut fragments = Vec::with_capacity(stages.len());
    let mut files = Vec::with_capacity(stages.len());
    let mut paths = HashSet::new();
    let mut rows = 0u64;
    for stage in stages {
        // Lance Schema::PartialEq compares fields only; table metadata is
        // independently durable and must agree across all successful stages.
        if stage.origin != origin || &stage.root != expected_root
            || stage.schema.fields != first.schema.fields || stage.schema.metadata != first.schema.metadata
        {
            return Err(Error::invalid_input("Dataset stages differ in exact origin, allocated root or schema"));
        }
        if let Some(file) = stage.output.as_ref() {
            let fragment = file.fragment();
            if !paths.insert(fragment.files[0].path.clone()) {
                return Err(Error::invalid_input("Dataset file allocations repeat"));
            }
            let count = fragment.physical_rows
                .ok_or_else(|| Error::invalid_input("Dataset stage has no row count"))?;
            rows = rows.checked_add(count as u64)
                .ok_or_else(|| Error::invalid_input("Dataset row count overflow"))?;
            fragments.push(fragment.clone());
            files.push(file.clone());
        }
    }
    Ok(CompletedDatasetOutput { schema: first.schema.clone(), fragments, files, rows })
}

fn require_replacement_base(original: &Manifest) -> Result<()> {
    if original.version == 0 || original.branch.is_some() || original.index_section.is_some()
        || !original.uses_stable_row_ids() || !original.uses_non_reusable_field_ids()
        || original.data_storage_format.lance_file_format() != ConcreteFileVersion::V2_2
        || !original.base_paths.is_empty() || !original.clustering.is_empty()
        || original.fragments.iter().any(|fragment|
            fragment.deletion_file.is_some() || !fragment.overlays.is_empty())
    {
        return Err(Error::invalid_input("Replacement requires an ordinary stable V2.2 source"));
    }
    crate::blob_contract::require_managed_dataset_schema(&arrow_schema::Schema::from(&original.schema))
        .map_err(Error::invalid_input)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use futures::TryStreamExt;
    use sha2::Digest;
    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use lance_io::object_store::ObjectStore as LanceStore;
    use object_store::{memory::InMemory, ObjectStore, ObjectStoreExt};
    use crate::{control_metadata::observe, physical_file::{self, METADATA_BUDGET}};

    #[test]
    fn creates_real_v22_candidates_with_stable_ids_empty_schema_and_nullable_evolution() {
        tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap().block_on(async {
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("label", DataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int32Array::from(vec![10, 20, 30])),
                Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])),
            ]).unwrap();
            for empty in [false, true] {
                let root = Path::from(if empty { "empty" } else { "rows" });
                let mut stage = DatasetOverwriteStage::open_initial(root.clone(), &std::env::temp_dir(),
                    1_048_576, 65_536, schema.clone()).unwrap();
                if !empty { stage.write(&batch).await.unwrap(); }
                let summary = stage.finish().await.unwrap();
                let allocated_name = "initial.lance";
                let output = if let Some(summary) = summary {
                    // Small isolated fixture only; real sinks stream the closed stage.
                    let mut bytes = Vec::new();
                    stage.transfer_into(&mut bytes, &mut [0; 257]).unwrap();
                    assert_eq!(bytes.len() as u64, summary.size_bytes);
                    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                    let path = root.clone().join("data").join(allocated_name);
                    store.put(&path, bytes.into()).await.unwrap();
                    let receipt = observe(store.as_ref(), &path, None).await.unwrap();
                    Some(ExactObject::new(store, receipt, 1_048_576).unwrap())
                } else { None };
                let mut prepared = stage.prepare_initial(output.as_ref().map(|object| (allocated_name, object)),
                    &"c".repeat(64), Uuid::new_v4(), 1_765_000_000_000_000_000, METADATA_BUDGET)
                    .await.unwrap();
                assert_eq!(prepared.transaction.read_version, 0);
                assert_eq!(prepared.manifest.version, 1);
                assert_eq!(prepared.manifest.next_row_id, if empty { 0 } else { 3 });
                assert_eq!(prepared.manifest.fragments.len(), usize::from(!empty));
                assert_eq!(prepared.files.len(), usize::from(!empty));
                if let Some(object) = &output {
                    assert_eq!(prepared.files[0].receipt(), object.original_metadata());
                    assert_ne!(prepared.files[0].content_sha256(), [0; 32]);
                }
                assert!(prepared.manifest.uses_stable_row_ids());
                assert!(prepared.manifest.uses_non_reusable_field_ids());
                let decoded_txn = Transaction::try_from(pb::Transaction::decode(prepared.transaction_bytes.as_slice()).unwrap()).unwrap();
                assert_eq!(decoded_txn.uuid, prepared.transaction.uuid);
                let sdk = LanceStore::memory();
                let transaction_location = Path::from(format!("_transactions/{}", prepared.manifest.transaction_file.as_deref().unwrap()));
                sdk.inner.put(&transaction_location, prepared.transaction_bytes.into()).await.unwrap();
                let location = Path::from("initial-candidate.manifest");
                let transaction = lance_table::format::Transaction::try_from(&prepared.transaction).unwrap();
                let written = lance_table::io::commit::write_manifest_file_to_path(
                    &sdk, &mut prepared.manifest, None, &location, Some(transaction)).await.unwrap();
                let reopened = lance_table::io::manifest::read_manifest(&sdk, &location, Some(written.size as u64)).await.unwrap();
                assert_eq!(reopened.fragments, prepared.manifest.fragments);
                assert_eq!(reopened.next_row_id, prepared.manifest.next_row_id);
                assert_eq!(ArrowSchema::from(&reopened.schema), *schema);
                if let Some(output) = output {
                    qualify_nullable_field_add(&sdk, &location, &reopened, &root, &output).await;
                    let reader = physical_file::open_exact_file(output,
                        ConcreteFileVersion::V2_2, 3, None, METADATA_BUDGET).await.unwrap();
                    let mut rows = physical_file::read_projected(&reader, &["id", "label"], 0..3, 2).await.unwrap();
                    let mut batches = Vec::new();
                    while let Some(decoded) = rows.try_next().await.unwrap() {
                        assert!(decoded.num_rows() <= 2);
                        batches.push(decoded);
                    }
                    let decoded = arrow_select::concat::concat_batches(&schema, batches.iter()).unwrap();
                    assert_eq!(decoded, batch);
                }
            }
        });
    }
    #[test]
    fn ordinary_large_list_and_narrow_dictionary_stage_reopens_exact_values() {
        use arrow_array::{
            builder::{LargeListBuilder, StringBuilder},
            types::Int8Type, Array, DictionaryArray, Int8Array, Int64Array, LargeListArray,
        };
        use std::collections::HashMap;

        tokio::runtime::Builder::new_multi_thread().worker_threads(2)
            .enable_all().build().unwrap().block_on(async {
            let element = Arc::new(Field::new("token", DataType::Utf8, true)
                .with_metadata(HashMap::from([("logical".into(), "token-sequence".into())])));
            let mut lists = LargeListBuilder::new(StringBuilder::new()).with_field(element.clone());
            lists.values().append_value("lake");
            lists.values().append_null();
            lists.values().append_value("river");
            lists.append(true);
            lists.append(false);
            lists.append(true);
            lists.values().append_value("harbor");
            lists.append(true);
            let dictionary = DictionaryArray::<Int8Type>::try_new(
                Int8Array::from(vec![Some(1), None, Some(0), Some(2)]),
                Arc::new(StringArray::from(vec!["lake", "warehouse", "river"])),
            ).unwrap();
            let schema = Arc::new(ArrowSchema::new_with_metadata(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("sequence", DataType::LargeList(element), true),
                Field::new("label", dictionary.data_type().clone(), true)
                    .with_metadata(HashMap::from([("logical".into(), "label".into())])),
            ], HashMap::from([("dataset".into(), "ordinary-sequence".into())])));
            let batch = RecordBatch::try_new(schema.clone(), vec![
                Arc::new(Int64Array::from(vec![11, 12, 13, 14])),
                Arc::new(lists.finish()),
                Arc::new(dictionary),
            ]).unwrap();

            // The actual ordinary stage uses the pinned SDK file writer, not
            // an Arrow-only substitute or an externally constructed receipt.
            let root = Path::from("ordinary-sequence");
            let mut stage = DatasetOverwriteStage::open_initial(root.clone(), &std::env::temp_dir(),
                1_048_576, 65_536, schema.clone()).unwrap();
            stage.write(&batch).await.unwrap();
            let summary = stage.finish().await.unwrap().unwrap();
            let mut bytes = Vec::new(); // This fixture contains only four rows.
            stage.transfer_into(&mut bytes, &mut [0; 257]).unwrap();
            assert_eq!(bytes.len() as u64, summary.size_bytes);

            let allocated_name = "ordinary-sequence.lance";
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let path = root.join("data").join(allocated_name);
            store.put(&path, bytes.into()).await.unwrap();
            let receipt = observe(store.as_ref(), &path, None).await.unwrap();
            let output = ExactObject::new(store, receipt, 1_048_576).unwrap();
            let prepared = stage.prepare_initial(Some((allocated_name, &output)), &"c".repeat(64),
                Uuid::new_v4(), 1_765_000_000_000_000_000, METADATA_BUDGET).await.unwrap();
            assert_eq!(prepared.manifest.version, 1);
            assert_eq!(prepared.manifest.next_row_id, 4);
            assert!(prepared.manifest.uses_stable_row_ids());
            assert_eq!(prepared.files[0].receipt(), output.original_metadata());
            assert_eq!(ArrowSchema::from(&prepared.manifest.schema), *schema);

            // An independent official SDK reader reopens the original staged
            // bytes and returns the real selected user values in bounded batches.
            let reader = physical_file::open_exact_file(output,
                ConcreteFileVersion::V2_2, 4, None, METADATA_BUDGET).await.unwrap();
            let batches = physical_file::read_projected(&reader, &["id", "sequence", "label"], 0..4, 2)
                .await.unwrap().try_collect::<Vec<_>>().await.unwrap();
            let mut actual = Vec::new();
            for decoded in batches {
                assert!(decoded.num_rows() <= 2);
                assert_eq!(decoded.schema().field(1).data_type(), schema.field(1).data_type());
                assert_eq!(decoded.schema().field(2).data_type(), schema.field(2).data_type());
                let ids = decoded.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let lists = decoded.column(1).as_any().downcast_ref::<LargeListArray>().unwrap();
                let labels = decoded.column(2).as_any().downcast_ref::<DictionaryArray<Int8Type>>().unwrap();
                let dictionary = labels.values().as_any().downcast_ref::<StringArray>().unwrap();
                for row in 0..decoded.num_rows() {
                    let sequence = if lists.is_null(row) {
                        None
                    } else {
                        let values = lists.value(row);
                        Some(values.as_any().downcast_ref::<StringArray>().unwrap().iter()
                            .map(|value| value.map(str::to_owned)).collect::<Vec<_>>())
                    };
                    let label = if labels.is_null(row) { None } else {
                        Some(dictionary.value(labels.keys().value(row) as usize).to_owned())
                    };
                    actual.push((ids.value(row), sequence, label));
                }
            }
            assert_eq!(actual, vec![
                (11, Some(vec![Some("lake".into()), None, Some("river".into())]), Some("warehouse".into())),
                (12, None, None),
                (13, Some(vec![]), Some("lake".into())),
                (14, Some(vec![Some("harbor".into())]), Some("river".into())),
            ]);
        });
    }

    async fn qualify_nullable_field_add(
        sdk: &LanceStore, initial_path: &Path, initial: &Manifest, root: &Path, data: &ExactObject,
    ) {
        use crate::{
            accepted_objects::{AcceptedObjects, SnapshotAuthority},
            modern_snapshot_change::{build_ordinary_change, prepare_nullable_field, PreparedSnapshotChange},
            row_lineage::StableRowScope,
            schema_projection::read_visible_projection,
        };
        use arrow_array::Array;

        async fn persist_candidate(
            sdk: &LanceStore, path: &Path, prepared: PreparedSnapshotChange,
        ) -> (Manifest, [u8; 32]) {
            let frozen = prepared.freeze_candidate(&std::env::temp_dir(), METADATA_BUDGET).await.unwrap();
            let txn_path = Path::from(format!("_transactions/{}", frozen.transaction_file));
            sdk.inner.put(&txn_path, frozen.transaction_bytes.clone().into()).await.unwrap();
            assert_eq!(<[u8; 32]>::from(sha2::Sha256::digest(
                sdk.inner.get(&txn_path).await.unwrap().bytes().await.unwrap())),
                frozen.transaction_sha256);
            sdk.inner.put(path, frozen.manifest_bytes.into()).await.unwrap();
            let receipt = observe(sdk.inner.as_ref(), path, None).await.unwrap();
            let size = receipt.size;
            let actual = sdk.inner.get(path).await.unwrap().bytes().await.unwrap();
            let digest = <[u8; 32]>::from(sha2::Sha256::digest(&actual));
            assert_eq!(digest, frozen.candidate_manifest_sha256);
            let reopened = lance_table::io::manifest::read_manifest(sdk, path, Some(size)).await.unwrap();
            assert_eq!(reopened.version, frozen.version);
            (reopened, digest)
        }

        // Actual initial SDK creation allocated non-reusable persistent IDs.
        // Remove one column and then add the same name with a different type;
        // the old carrier must never supply the new logical field.
        let original_bytes = sdk.inner.get(initial_path).await.unwrap().bytes().await.unwrap();
        let original_sha = <[u8; 32]>::from(sha2::Sha256::digest(&original_bytes));
        let old_label = initial.schema.fields.iter().find(|field| field.name == "label").unwrap().id;
        let mut dropped_schema = initial.schema.clone();
        dropped_schema.fields.retain(|field| field.name != "label");
        let drop = build_ordinary_change(initial, original_sha,
            Operation::Project { schema: dropped_schema, preserves_nullability: true },
            &"f".repeat(64), Uuid::new_v4(), initial.timestamp_nanos + 1, METADATA_BUDGET).unwrap();
        let drop_path = root.clone().join("dropped-candidate.manifest");
        let (dropped, drop_sha) = persist_candidate(sdk, &drop_path, drop).await;
        assert_eq!(dropped.max_allocated_field_id, initial.max_allocated_field_id);
        assert_eq!(dropped.fragments, initial.fragments);
        let allocated = dropped.max_field_id() + 1;
        assert!(allocated > old_label);
        let addition = prepare_nullable_field(&dropped, drop_sha,
            &Field::new("label", DataType::Int64, true), allocated, &"e".repeat(64),
            Uuid::new_v4(), dropped.timestamp_nanos + 1, METADATA_BUDGET).unwrap();
        assert!(matches!(&addition.transaction.operation, Operation::Merge { .. }));
        let added_path = root.clone().join("nullable-field-candidate.manifest");
        let (added, added_sha) = persist_candidate(sdk, &added_path, addition).await;
        assert_eq!(added.max_allocated_field_id, Some(allocated));
        assert_eq!(added.fragments, initial.fragments);
        assert_eq!(added.next_row_id, initial.next_row_id);
        assert_eq!(added.schema.fields.last().unwrap().id, allocated);

        // Read the real unchanged carrier through the same exact retained
        // projection path (new typed nulls, old physical IDs and row lineage).
        let objects = AcceptedObjects {
            authority: SnapshotAuthority::verified(added_path, added.version,
                added_sha.iter().map(|byte| format!("{byte:02x}")).collect::<String>()),
            base_roots: [(None, root.clone())].into_iter().collect(),
            receipts: [((None, data.location().clone()), data.clone())].into_iter().collect(),
        };
        let scope = StableRowScope::from_manifest("nullable-field-add".to_owned(), &added,
            &objects, 3, METADATA_BUDGET).await.unwrap();
        let selected = [2, 0, 1].into_iter().map(|id| scope.resolve(id).unwrap()).collect::<Vec<_>>();
        let decoded = read_visible_projection(&added, &objects, &selected, &["label", "id"],
            METADATA_BUDGET, METADATA_BUDGET as usize).await.unwrap();
        assert_eq!(decoded.column(0).data_type(), &DataType::Int64);
        assert_eq!(decoded.column(0).null_count(), 3);
        let ids = decoded.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(ids.iter().collect::<Vec<_>>(), vec![Some(30), Some(10), Some(20)]);
    }

    #[test]
    fn assembles_multiple_closed_files_in_attempt_order_without_row_materialization() {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2).enable_all().build().unwrap().block_on(async {
                use lance_table::{format::RowIdMeta, rowids::read_row_ids};
                let schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("id", DataType::Int32, false),
                ]));
                let root = Path::from("multipart-initial");
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                let spill = std::env::temp_dir().join(format!("dataset-stages-{}", Uuid::new_v4()));
                std::fs::create_dir(&spill).unwrap();
                let files = ["first.lance", "empty.lance", "last.lance"];
                let values = [vec![10, 20, 30], vec![], vec![40, 50]];
                let mut completed = Vec::new();
                let mut outputs = Vec::new();
                for (name, values) in files.iter().zip(&values) {
                    let mut stage = DatasetOverwriteStage::open_initial(
                        root.clone(), &spill, 1_048_576, 65_536, schema.clone(),
                    ).unwrap();
                    assert_eq!(std::fs::read_dir(&spill).unwrap().count(), 1);
                    let batch = RecordBatch::try_new(
                        schema.clone(), vec![Arc::new(Int32Array::from(values.clone()))],
                    ).unwrap();
                    stage.write(&batch).await.unwrap();
                    let output = if let Some(summary) = stage.finish().await.unwrap() {
                        let mut bytes = Vec::new();
                        stage.transfer_into(&mut bytes, &mut [0; 257]).unwrap();
                        assert_eq!(bytes.len() as u64, summary.size_bytes);
                        let path = root.clone().join("data").join(*name);
                        store.put(&path, bytes.into()).await.unwrap();
                        let receipt = observe(store.as_ref(), &path, None).await.unwrap();
                        Some(ExactObject::new(store.clone(), receipt, 1_048_576).unwrap())
                    } else { None };
                    completed.push(stage.complete_file(output.as_ref().map(|object| (*name, object))).await.unwrap());
                    // Metadata is ready for assembly while the caller still owns the stage.
                    assert!(std::fs::read_dir(&spill).unwrap().next().is_none());
                    outputs.push(output);
                }
                std::fs::remove_dir(&spill).unwrap();
                let mut prepared = DatasetOverwriteStage::prepare_initial_many(
                    &completed, &"d".repeat(64), Uuid::new_v4(), 1_765_000_000_000_000_000, METADATA_BUDGET,
                ).unwrap();
                assert_eq!(prepared.manifest.version, 1);
                assert_eq!(prepared.manifest.next_row_id, 5);
                assert_eq!(prepared.manifest.fragments.len(), 2);
                assert_eq!(prepared.files.len(), 2);
                for (file, source_index) in prepared.files.iter().zip([0, 2]) {
                    let original = outputs[source_index].as_ref().unwrap();
                    assert_eq!(file.receipt(), original.original_metadata());
                    let mut digest = sha2::Sha256::new();
                    let mut bytes = original.stream_range(0..original.size(), 65_536).await.unwrap();
                    while let Some(chunk) = bytes.try_next().await.unwrap() {
                        sha2::Digest::update(&mut digest, chunk);
                    }
                    assert_eq!(<[u8; 32]>::from(sha2::Digest::finalize(digest)), file.content_sha256());
                }
                let sdk = LanceStore::memory();
                let location = Path::from("multifile-candidate.manifest");
                let transaction = lance_table::format::Transaction::try_from(&prepared.transaction).unwrap();
                let written = lance_table::io::commit::write_manifest_file_to_path(
                    &sdk, &mut prepared.manifest, None, &location, Some(transaction),
                ).await.unwrap();
                let opened = lance_table::io::manifest::read_manifest(
                    &sdk, &location, Some(written.size as u64),
                ).await.unwrap();
                assert_eq!(opened.fragments, prepared.manifest.fragments);
                assert_eq!(opened.next_row_id, 5);
                for (fragment, source_index, expected_ids) in [
                    (&opened.fragments[0], 0, vec![0, 1, 2]),
                    (&opened.fragments[1], 2, vec![3, 4]),
                ] {
                    assert_eq!(fragment.files[0].path, files[source_index]);
                    assert_eq!(fragment.physical_rows.unwrap(), values[source_index].len());
                    let Some(RowIdMeta::Inline(bytes)) = fragment.row_id_meta.as_ref() else {
                        panic!("small ordinary SDK fragments have inline stable row IDs");
                    };
                    assert_eq!(read_row_ids(bytes).unwrap().iter().collect::<Vec<_>>(), expected_ids);
                    let file = physical_file::open_exact_file(
                        outputs[source_index].as_ref().unwrap().clone(),
                        ConcreteFileVersion::V2_2, values[source_index].len() as u64, None, METADATA_BUDGET,
                    ).await.unwrap();
                    let mut batch = physical_file::read_projected(
                        &file, &["id"], 0..values[source_index].len() as u64, 2,
                    ).await.unwrap();
                    let mut actual = Vec::new();
                    while let Some(next) = batch.try_next().await.unwrap() {
                        assert!(next.num_rows() <= 2);
                        actual.extend(next.column(0).as_any().downcast_ref::<Int32Array>().unwrap().values().iter().copied());
                    }
                    assert_eq!(actual, values[source_index]);
                }
            });
    }

    #[test]
    fn replaces_exact_modern_dataset_with_fresh_field_and_row_identity() {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2).enable_all().build().unwrap().block_on(async {
                use crate::{
                    modern_read::{ReadMembership, SnapshotReadInput, SnapshotReadSession},
                    semantic_schema_v3::SemanticSchemaIdentityV3,
                };
                use lance_table::{format::RowIdMeta, rowids::read_row_ids};
                use std::collections::HashMap;

                let old_schema = Arc::new(ArrowSchema::new(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("old_label", DataType::Utf8, true),
                ]));
                let new_schema = Arc::new(ArrowSchema::new_with_metadata(vec![
                    Field::new("id", DataType::Int32, false),
                    Field::new("new_label", DataType::Utf8, true),
                ], HashMap::from([("description".into(), "ordinary replacement".into())])));
                let root = Path::from("exact-replacement");
                let sdk = LanceStore::memory();
                let store = sdk.inner.clone();
                let mut first = DatasetOverwriteStage::open_initial(
                    root.clone(), &std::env::temp_dir(), 1_048_576, 65_536, old_schema.clone(),
                ).unwrap();
                let initial_rows = RecordBatch::try_new(old_schema.clone(), vec![
                    Arc::new(Int32Array::from(vec![1, 2])),
                    Arc::new(StringArray::from(vec![Some("old"), None])),
                ]).unwrap();
                first.write(&initial_rows).await.unwrap();
                let original_output = transfer(&mut first, &store, &root, "original.lance").await.unwrap();
                let source_intent = "a".repeat(64);
                let mut initial = first.prepare_initial(
                    Some(("original.lance", &original_output)), &source_intent, Uuid::new_v4(),
                    1_765_000_000_000_000_000, METADATA_BUDGET,
                ).await.unwrap();
                drop(first);
                let source_path = root.clone().join("_pangrova").join("prepared")
                    .join(format!("{source_intent}.manifest"));
                let source_transaction = lance_table::format::Transaction::try_from(&initial.transaction).unwrap();
                lance_table::io::commit::write_manifest_file_to_path(
                    &sdk, &mut initial.manifest, None, &source_path, Some(source_transaction),
                ).await.unwrap();
                let source_bytes = store.get(&source_path).await.unwrap().bytes().await.unwrap();
                let source_hash: [u8; 32] = sha2::Sha256::digest(&source_bytes).into();
                let source_receipt = observe(store.as_ref(), &source_path, None).await.unwrap();
                let session = SnapshotReadSession::open(SnapshotReadInput {
                    membership: ReadMembership::CatalogV3 {
                        id: source_intent,
                        schema_identity: SemanticSchemaIdentityV3::from_arrow(&old_schema),
                    },
                    version: 1,
                    manifest_sha256: source_hash,
                    manifest: ExactObject::new(store.clone(), source_receipt, 1_048_576).unwrap(),
                    dataset_root: root.clone(),
                    bases: HashMap::new(),
                    objects: HashMap::from([((None, original_output.location().clone()), original_output.clone())]),
                }, 1_048_576, METADATA_BUDGET, METADATA_BUDGET as usize).await.unwrap();

                let mut completed = Vec::new();
                let mut outputs = Vec::new();
                let values = [vec![10, 20], vec![30]];
                for (index, ids) in values.iter().enumerate() {
                    let mut stage = session.stage_ordinary_replacement(
                        &std::env::temp_dir(), 1_048_576, 65_536, new_schema.clone(),
                    ).await.unwrap();
                    let batch = RecordBatch::try_new(new_schema.clone(), vec![
                        Arc::new(Int32Array::from(ids.clone())),
                        Arc::new(StringArray::from(vec![Some("new"); ids.len()])),
                    ]).unwrap();
                    stage.write(&batch).await.unwrap();
                    let name = format!("replacement-{index}.lance");
                    let output = transfer(&mut stage, &store, &root, &name).await.unwrap();
                    completed.push(stage.complete_file(Some((&name, &output))).await.unwrap());
                    drop(stage);
                    outputs.push(output);
                }
                let next_time = initial.manifest.timestamp_nanos + 1;
                let mut replaced = session.prepare_ordinary_replacement_many(
                    &completed, &"b".repeat(64), Uuid::new_v4(), next_time,
                ).await.unwrap();
                assert_eq!(replaced.source_manifest_sha256, source_hash);
                assert_eq!(replaced.transaction.read_version, 1);
                assert_eq!(replaced.manifest.version, 2);
                assert_eq!(replaced.manifest.next_row_id, 5);
                assert_eq!(replaced.manifest.max_fragment_id, Some(2));
                assert!(replaced.manifest.schema.fields_pre_order().all(
                    |field| field.id > initial.manifest.max_field_id()));
                assert_eq!(replaced.manifest.max_allocated_field_id, Some(3));
                assert_eq!(replaced.files.len(), 2);
                let location = root.clone().join("isolated-replacement-candidate.manifest");
                let transaction = lance_table::format::Transaction::try_from(&replaced.transaction).unwrap();
                let receipt = lance_table::io::commit::write_manifest_file_to_path(
                    &sdk, &mut replaced.manifest, None, &location, Some(transaction),
                ).await.unwrap();
                let reopened = lance_table::io::manifest::read_manifest(&sdk, &location, Some(receipt.size as u64))
                    .await.unwrap();
                assert_eq!(reopened.fragments, replaced.manifest.fragments);
                assert_eq!(reopened.max_allocated_field_id, Some(3));
                assert_eq!(reopened.schema.metadata, *new_schema.metadata());
                for (index, ids) in values.iter().enumerate() {
                    let fragment = &reopened.fragments[index];
                    assert_eq!(fragment.id, index as u64 + 1);
                    assert_eq!(replaced.files[index].receipt(), outputs[index].original_metadata());
                    let Some(RowIdMeta::Inline(bytes)) = &fragment.row_id_meta else {
                        panic!("Small ordinary replacement rows have inline stable IDs");
                    };
                    let expected_ids = if index == 0 { vec![2, 3] } else { vec![4] };
                    assert_eq!(read_row_ids(bytes).unwrap().iter().collect::<Vec<_>>(), expected_ids);
                    let file = physical_file::open_exact_file(
                        outputs[index].clone(), ConcreteFileVersion::V2_2, ids.len() as u64, None, METADATA_BUDGET,
                    ).await.unwrap();
                    let mut rows = physical_file::read_projected(&file, &["id", "new_label"], 0..ids.len() as u64, 1)
                        .await.unwrap();
                    let mut actual = Vec::new();
                    while let Some(batch) = rows.try_next().await.unwrap() {
                        actual.extend(batch.column(0).as_any().downcast_ref::<Int32Array>().unwrap().values().iter().copied());
                    }
                    assert_eq!(&actual, ids);
                }
                // Empty replacement has no staged data file and never resets
                // either of the original durable ID high water marks.
                let mut empty = session.stage_ordinary_replacement(
                    &std::env::temp_dir(), 1_048_576, 65_536, new_schema.clone(),
                ).await.unwrap();
                assert!(empty.finish().await.unwrap().is_none());
                let empty_file = empty.complete_file(None).await.unwrap();
                let prepared_empty = session.prepare_ordinary_replacement_many(
                    &[empty_file], &"c".repeat(64), Uuid::new_v4(), next_time,
                ).await.unwrap();
                assert!(prepared_empty.manifest.fragments.is_empty());
                assert_eq!(prepared_empty.manifest.next_row_id, 2);
                assert_eq!(prepared_empty.manifest.max_fragment_id, Some(0));
                assert_eq!(prepared_empty.manifest.max_allocated_field_id, Some(3));
                // Both candidates are purely private. The original manifest
                // and original allocated data remain byte-identical/readable.
                assert_eq!(store.get(&source_path).await.unwrap().bytes().await.unwrap(), source_bytes);
                let original_reader = physical_file::open_exact_file(
                    original_output, ConcreteFileVersion::V2_2, 2, None, METADATA_BUDGET,
                ).await.unwrap();
                let mut original = physical_file::read_projected(&original_reader, &["id", "old_label"], 0..2, 2)
                    .await.unwrap();
                assert_eq!(original.try_next().await.unwrap().unwrap(), initial_rows);
            });
    }

    #[test]
    fn retries_initial_preparation_from_the_same_sealed_file_and_receipt() {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let schema = Arc::new(ArrowSchema::new(vec![Field::new("id", DataType::Int32, false)]));
            let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![7, 9]))]).unwrap();
            let root = Path::from("initial-retry");
            let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
            let spill = std::env::temp_dir().join(format!("dataset-stages-{}", Uuid::new_v4()));
            std::fs::create_dir(&spill).unwrap();
            let mut stage = DatasetOverwriteStage::open_initial(
                root.clone(), &spill, 1_048_576, 65_536, schema,
            ).unwrap();
            stage.write(&batch).await.unwrap();
            let name = "rows.lance";
            let output = transfer(&mut stage, &store, &root, name).await.unwrap();
            let allocated = Some((name, &output));
            let intent = "e".repeat(64);
            let transaction = Uuid::new_v4();
            let timestamp = 1_765_000_000_000_000_000;

            let err = stage.prepare_initial(allocated, &intent, transaction, timestamp, 1)
                .await.err().expect("one byte cannot hold the SDK transaction");
            assert!(err.to_string().contains("Initial transaction exceeds its metadata budget"));
            let mut retried_bytes = Vec::new();
            stage.transfer_into(&mut retried_bytes, &mut [0; 257]).unwrap();
            let original_bytes = store.get(output.location()).await.unwrap().bytes().await.unwrap();
            assert_eq!(retried_bytes.as_slice(), original_bytes.as_ref());

            let candidate = stage.prepare_initial(allocated, &intent, transaction, timestamp, METADATA_BUDGET)
                .await.unwrap();
            std::fs::remove_dir(&spill).unwrap();
            let replay = stage.prepare_initial(allocated, &intent, transaction, timestamp, METADATA_BUDGET)
                .await.unwrap();
            assert_eq!(candidate.transaction_bytes, replay.transaction_bytes);
            assert_eq!(candidate.manifest.fragments, replay.manifest.fragments);
            assert_eq!(replay.manifest.next_row_id, 2);
            assert_eq!(replay.files[0].receipt(), output.original_metadata());
            assert_eq!(replay.files[0].content_sha256(), <[u8; 32]>::from(sha2::Sha256::digest(&original_bytes)));
        });
    }

    async fn transfer(
        stage: &mut DatasetOverwriteStage, store: &Arc<dyn ObjectStore>, root: &Path, name: &str,
    ) -> Option<ExactObject> {
        let summary = stage.finish().await.unwrap()?;
        let mut payload = Vec::new();
        stage.transfer_into(&mut payload, &mut [0; 257]).unwrap();
        assert_eq!(payload.len() as u64, summary.size_bytes);
        let location = root.clone().join("data").join(name);
        store.put(&location, payload.into()).await.unwrap();
        let receipt = observe(store.as_ref(), &location, None).await.unwrap();
        Some(ExactObject::new(store.clone(), receipt, 1_048_576).unwrap())
    }

}
