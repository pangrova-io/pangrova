//! Ordinary initial Dataset staging against the pinned official Lance SDK.
//! The caller owns the original allocated output root and any storage write.
//! This module returns SDK candidate metadata, never a catalog publication.
use std::path::Path as FsPath;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use lance_core::{datatypes::Schema, Error, Result};
use lance_file::{version::ConcreteFileVersion, versions, writer::FileWriteSummary};
use lance_table::{
    format::{pb, DataFile, DataStorageFormat, Fragment, Manifest, ManifestBuildConfig},
    transaction::{validate_operation, Operation, Transaction, TransactionBuilder},
};
use object_store::path::Path;
use prost::Message;
use uuid::Uuid;

use crate::{exact_object::ExactObject, modern_staged_writer::ModernStagedWriter};

pub(crate) struct PreparedInitialSnapshot {
    pub(crate) transaction: Transaction,
    pub(crate) transaction_bytes: Vec<u8>,
    pub(crate) manifest: Manifest,
}

/// One ordinary bounded, allocated file (or an empty, declared-schema
/// dataset). No source manifest or fabricated source identity exists yet.
pub(crate) struct InitialDatasetStage {
    schema: Schema,
    root: Path,
    writer: ModernStagedWriter,
}

impl InitialDatasetStage {
    pub(crate) fn open(
        root: Path,
        parent: &FsPath,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        arrow_schema: SchemaRef,
    ) -> Result<Self> {
        let mut schema = Schema::try_from(arrow_schema.as_ref())?;
        // New datasets use the SDK's own non-reusable field-ID allocation.
        schema.try_assign_new_table_field_ids()?;
        let writer = ModernStagedWriter::open_for_accepted_schema(
            parent, spill_bytes, writer_cache_bytes, ConcreteFileVersion::V2_2, &schema,
        )?;
        Ok(Self { schema, root, writer })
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
    pub(crate) async fn prepare(
        &self,
        output: Option<(&str, &ExactObject)>,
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
        let format = ConcreteFileVersion::V2_2;
        let mut fragments = Vec::new();
        let rows = match (self.writer.completed_facts()?, output) {
            (None, None) => 0,
            (Some(facts), Some((allocated_name, object))) => {
                facts.verify_allocated_output(&self.root, allocated_name, object).await?;
                if facts.format != format
                    || !facts.semantic_schema.matches(&arrow_schema::Schema::from(&self.schema))
                {
                    return Err(Error::invalid_input("Initial Dataset schema differs from its closed stage"));
                }
                let (fields, columns) = versions::data_file_columns(format, &self.schema);
                if fields != facts.field_ids || columns != facts.column_indices {
                    return Err(Error::invalid_input("Initial Dataset physical field map differs from its schema"));
                }
                let rows = usize::try_from(facts.summary.num_rows)
                    .map_err(|_| Error::invalid_input("Initial Dataset row count exceeds the SDK domain"))?;
                let bytes = std::num::NonZeroU64::new(facts.summary.size_bytes)
                    .ok_or_else(|| Error::invalid_input("Initial Dataset has no physical bytes"))?;
                let mut fragment = Fragment::new(0).with_physical_rows(rows);
                fragment.files.push(DataFile::new(allocated_name, fields, columns, format, Some(bytes), None));
                fragments.push(fragment);
                rows
            }
            _ => return Err(Error::invalid_input("Initial Dataset stage and allocated output disagree")),
        };
        let operation = Operation::Overwrite {
            fragments: fragments.clone(),
            schema: self.schema.clone(),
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
            || manifest.next_row_id != rows as u64
            || manifest.schema.fields != self.schema.fields
            || manifest.schema.metadata != self.schema.metadata
            || manifest.data_storage_format.lance_file_format() != format
            || manifest.timestamp_nanos != timestamp_nanos
            || manifest.tag.as_deref() != Some(intent_id)
            || manifest.transaction_file.as_deref() != Some(transaction_file.as_str())
            || manifest.fragments.len() != fragments.len()
            || !manifest.fragments.iter().zip(&fragments).all(|(actual, staged)| {
                actual.id == 0 && actual.files == staged.files
                    && actual.physical_rows == Some(rows)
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
        Ok(PreparedInitialSnapshot { transaction, transaction_bytes, manifest })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use futures::TryStreamExt;
    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use lance_io::object_store::ObjectStore as LanceStore;
    use object_store::{memory::InMemory, ObjectStore, ObjectStoreExt};
    use crate::{control_metadata::observe, physical_file::{self, METADATA_BUDGET}};

    #[test]
    fn creates_real_v22_candidate_with_stable_ids_and_empty_schema() {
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
                let mut stage = InitialDatasetStage::open(root.clone(), &std::env::temp_dir(),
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
                let mut prepared = stage.prepare(output.as_ref().map(|object| (allocated_name, object)),
                    &"c".repeat(64), Uuid::new_v4(), 1_765_000_000_000_000_000, METADATA_BUDGET)
                    .await.unwrap();
                assert_eq!(prepared.transaction.read_version, 0);
                assert_eq!(prepared.manifest.version, 1);
                assert_eq!(prepared.manifest.next_row_id, if empty { 0 } else { 3 });
                assert_eq!(prepared.manifest.fragments.len(), usize::from(!empty));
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
}
