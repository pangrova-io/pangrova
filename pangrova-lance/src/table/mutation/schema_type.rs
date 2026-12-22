//! A closed single-fragment rewrite on an immutable source. Preserve the
//! fragment and its inline row lineage, and allocate a new permanent field ID.
//! The catalog owns all three exact outputs and the publication barrier.
use super::*;
use crate::canonical::pangrova::protocol::v2::{
    observe_schema_mutation_result::Change as ObservedChange, LanceObservedMutationManifest,
    LanceChangeColumnType, LanceReadObjectReceipt, PrepareSchemaEvolutionRequest,
    SchemaEvolutionOperation,
};
use crate::write::mutation_source::digest32;
use crate::write::snapshot_change::{build_ordinary_change_with_mark, PreparedSnapshotChange};
use arrow_array::Int32Array;
use lance_core::datatypes::{Field as LanceField, Schema as LanceSchema};
use lance_file::{version::ConcreteFileVersion, versions, writer::FileWriterOptions};
use lance_table::{format::DataFile, transaction::Operation};
use object_store::ObjectStoreExt;
use std::num::NonZeroU64;

const MAX_DATA_BYTES: u64 = 512 * 1024;
const V2: ConcreteFileVersion = ConcreteFileVersion::V2_0;

struct Widening {
    schema: LanceSchema,
    position: usize,
    rows: usize,
    filename: String,
}

impl Widening {
    fn project(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let mut columns = batch.columns().to_owned();
        let old = columns[self.position].as_any().downcast_ref::<Int32Array>()
            .ok_or_else(|| invalid("Original type-change column is not INT32"))?;
        columns[self.position] = Arc::new(Int64Array::from_iter(old.iter().map(|v| v.map(i64::from))));
        RecordBatch::try_new(Arc::new(Schema::from(&self.schema)), columns).map_err(Into::into)
    }

    fn fragment(&self, source: &Fragment, bytes: u64) -> Result<Fragment> {
        let size = NonZeroU64::new(bytes).filter(|n| n.get() <= MAX_DATA_BYTES)
            .ok_or_else(|| invalid("Column rewrite exceeds its closed DATA grant"))?;
        let (fields, columns) = versions::data_file_columns(V2, &self.schema);
        let mut fragment = source.clone();
        fragment.files = vec![DataFile::new(&self.filename, fields, columns, V2, Some(size), None)];
        Ok(fragment)
    }

    // The SDK refreshes last-updated metadata only when it applies the
    // transaction. Preserve the exact original lineage in the transaction
    // and independently check the resulting version sequence in the manifest.
    fn committed(&self, mut fragment: Fragment, version: u64) -> Result<Fragment> {
        lance_table::rowids::version::refresh_row_latest_update_meta_for_full_frag_rewrite_cols(
            &mut fragment, version)?;
        Ok(fragment)
    }

    async fn encode(&self, batch: &RecordBatch) -> Result<Vec<u8>> {
        let path = Path::from(self.filename.as_str());
        let stage = Arc::new(crate::write::physical_stage::BoundedStore::private_metadata(path.clone(), MAX_DATA_BYTES));
        let sdk = crate::storage::sdk::scoped_lance_store(stage.clone());
        let mut writer = versions::create_writer(V2, sdk.create(&path).await?, self.schema.clone(),
            FileWriterOptions { data_cache_bytes: Some(64 * 1024), max_page_bytes: Some(64 * 1024),
                keep_original_array: Some(false) })?;
        writer.write_batch(batch).await?;
        let summary = writer.finish().await?;
        let actual = writer.field_id_to_column_indices();
        let (fields, columns) = versions::data_file_columns(V2, &self.schema);
        if summary.num_rows != self.rows as u64 || summary.size_bytes > MAX_DATA_BYTES
            || actual.len() != fields.len() || actual.iter().copied().collect::<BTreeMap<_, _>>()
                != crate::write::staged_writer::ordinary_column_map(&fields, &columns)? {
            return Err(invalid("Official cast encoder differs from the selected field map"));
        }
        drop(writer);
        let bytes = stage.inner.get(&path).await?.bytes().await?;
        if bytes.is_empty() || bytes.len() as u64 != summary.size_bytes {
            return Err(invalid("Official cast file differs from the closed stage"));
        }
        Ok(bytes.to_vec())
    }
}

async fn verify_data(data: &ExactObject, receipt: &LanceReadObjectReceipt, budget: u64) -> Result<()> {
    if data.size() == 0 || data.size() > MAX_DATA_BYTES || data.size() > budget {
        return Err(invalid("Type change requires a bounded DATA object"));
    }
    super::transaction_observe::read_exact_bytes(data, budget,
        digest32(receipt.content_sha256.as_ref()).map_err(invalid)?).await?;
    Ok(())
}

impl SnapshotReadSession {
    async fn widening(&self, request: &PrepareSchemaEvolutionRequest, change: &LanceChangeColumnType)
        -> Result<Widening> {
        self.require_complete_mutation_scope()?;
        self.manifest_object.verify().await?;
        let base = &self.manifest;
        let [fragment] = base.fragments.as_slice() else { return Err(invalid("Expected one ordinary fragment")); };
        let [file] = fragment.files.as_slice() else { return Err(invalid("Expected one ordinary file")); };
        let rows = fragment.physical_rows.ok_or_else(|| invalid("Missing original row count"))?;
        let source = request.source.as_ref().ok_or_else(|| invalid("Missing original cast source"))?;
        let intent = source.intent.as_ref().ok_or_else(|| invalid("Missing original cast intent"))?;
        let receipts = source.exact_receipts.as_ref().ok_or_else(|| invalid("Missing original closure"))?;
        let [original] = receipts.objects.as_slice() else { return Err(invalid("Missing original DATA receipt")); };
        let filename = format!("{}.lance", intent.transaction_uuid);
        let name = change.source_name.as_str();
        let target = crate::ffi::schema_evolution::decode_allocated_field(
            request, &change.arrow_field_schema, change.allocated_field_id, &change.field_allocation_id)
            .map_err(invalid)?;
        if request.operation != SchemaEvolutionOperation::ChangeColumnType as i32
            || !super::schema_mutation::simple_user_name(name)
            || *target != Field::new(name, DataType::Int64, true)
            || !base.uses_non_reusable_field_ids() || base.max_allocated_field_id.is_none()
            || base.max_field_id().checked_add(1) != Some(change.allocated_field_id)
            || base.data_storage_format.lance_file_format() != V2 || file.file_version()? != V2
            || fragment.deletion_file.is_some() || file.path == filename
            || !(1..=PAGE_ROWS).contains(&rows) || rows as u64 > self.row_budget
            || base.schema.fields.iter().any(|field| !matches!(field.data_type(), DataType::Int32 | DataType::Int64))
            || self.decoded_budget < 3 * MAX_DATA_BYTES as usize
        {
            return Err(invalid("Type change requires one bounded unindexed ordinary V2.0 integer fragment"));
        }
        let data = self.objects.file(base, file)?;
        verify_data(&data, original, self.metadata_budget).await?;
        let mut schema = base.schema.clone();
        let position = schema.fields.iter().position(|field| field.name == name && field.id == change.field_id)
            .ok_or_else(|| invalid("Cast field differs from the original allocation"))?;
        let column = &schema.fields[position];
        if !column.nullable || column.data_type() != DataType::Int32 || column.parent_id != -1
            || column.unenforced_primary_key_position.is_some() || column.unenforced_clustering_key_position.is_some()
            || !column.metadata.is_empty() || column.dictionary.is_some() {
            return Err(invalid("Expected the exact original nullable INT32 field"));
        }
        let mut replacement = LanceField::try_from(target.as_ref())?;
        let mut next = i64::from(change.allocated_field_id);
        replacement.try_set_id(-1, &mut next)?;
        schema.fields[position] = replacement;
        schema.validate_writable()?;
        schema.verify_primary_key()?;
        let count = crate::read::row_lineage::visit_inline_lineage(&base.fragments, base.version,
            base.next_row_id, self.metadata_budget, |_, _, _, _, _| Ok(()))?;
        if count != rows as u64 || self.stable_scope().await?.visible_rows() != count {
            return Err(invalid("Column rewrite changed the live stable population"));
        }
        Ok(Widening { schema, position, rows, filename })
    }

    async fn rewrite_batch(&self, rows: usize) -> Result<RecordBatch> {
        let fragment = &self.manifest.fragments[0];
        let budget = MetadataReadBudget::new(self.metadata_budget);
        let visible = PartitionVisibility::open(&self.manifest, &self.objects, fragment, self.row_budget, &budget).await?;
        let page = visible.page(0, rows).await?;
        let projection = OpenedFragmentProjection::open(&self.manifest, &self.objects, fragment,
            &self.manifest.schema, &budget, ProjectionSchemaContract::Ordinary).await?;
        let batch = projection.read_ordered(&page, self.decoded_budget / 3).await?;
        if batch.num_rows() != rows || page.next_offset() != rows as u64 {
            return Err(invalid("Column rewrite requires every original row in physical order"));
        }
        Ok(batch)
    }

    pub(crate) async fn prepare_type_change(&self, request: &PrepareSchemaEvolutionRequest,
        change: &LanceChangeColumnType, intent_id: &str, transaction: uuid::Uuid, timestamp: u128,
    ) -> Result<(PreparedSnapshotChange, Vec<u8>)> {
        let plan = self.widening(request, change).await?;
        let batch = plan.project(&self.rewrite_batch(plan.rows).await?)?;
        let data = plan.encode(&batch).await?;
        let updated = plan.fragment(&self.manifest.fragments[0], data.len() as u64)?;
        let operation = Operation::Merge { fragments: vec![updated.clone()], schema: plan.schema.clone(),
            preserves_nullability: true };
        let result = build_ordinary_change_with_mark(&self.manifest, self.manifest_sha256, operation,
            Some(change.allocated_field_id), intent_id, transaction, timestamp, self.metadata_budget, false)?;
        if result.manifest.fragments.as_slice() != [plan.committed(updated, result.manifest.version)?] || result.manifest.schema.fields != plan.schema.fields
            || result.manifest.next_row_id != self.manifest.next_row_id
            || result.manifest.max_fragment_id != self.manifest.max_fragment_id {
            return Err(invalid("SDK column rewrite changed original lineage or field allocation"));
        }
        Ok((result, data))
    }
}

impl SnapshotReadSession {
    /// Read the original and candidate independently. No new encoding, file
    /// allocation, or replacement transaction is allowed during observation.
    pub(crate) async fn observe_type_change(
        &self, request: &PrepareSchemaEvolutionRequest, change: &LanceChangeColumnType,
        base_receipt: LanceReadObjectReceipt, candidate_object: ExactObject,
        candidate_receipt: LanceReadObjectReceipt, transaction_object: ExactObject,
        transaction_receipt: LanceReadObjectReceipt, candidate_version: u64,
        data: ExactObject, data_receipt: &LanceReadObjectReceipt,
    ) -> Result<(LanceObservedMutationManifest, LanceObservedMutationManifest, ObservedChange)> {
        let plan = self.widening(request, change).await?;
        let intent = request.source.as_ref().and_then(|source| source.intent.as_ref())
            .ok_or_else(|| invalid("Missing original type-change intent"))?;
        let (actual, transaction, hash) = self.reopen_mutation_candidate(intent,
            &candidate_object, &candidate_receipt, &transaction_object, &transaction_receipt,
            candidate_version, Some(change.allocated_field_id)).await?;
        let expected = plan.fragment(&self.manifest.fragments[0], data.size())?;
        if data_receipt.relative_path != format!("data/{}", plan.filename)
            || actual.fragments.as_slice() != [plan.committed(expected.clone(), candidate_version)?] || actual.schema.fields != plan.schema.fields
            || actual.reader_feature_flags != self.manifest.reader_feature_flags
            || actual.writer_feature_flags != self.manifest.writer_feature_flags
            || !matches!(transaction.operation,
                Operation::Merge { fragments, schema, preserves_nullability: true }
                    if fragments.as_slice() == [expected] && schema.fields == actual.schema.fields
                        && schema.metadata == actual.schema.metadata) {
            return Err(invalid("Observed type change differs from its original schema and lineage"));
        }
        verify_data(&data, data_receipt, self.metadata_budget).await?;
        let candidate = SnapshotReadSession::open(SnapshotReadInput {
            membership: ReadMembership::CatalogV1 {
                id: intent.publication_intent_id.clone(),
                schema_sha256: legacy_digest(&Schema::from(&actual.schema))?,
            },
            version: candidate_version, manifest_sha256: hash, manifest: candidate_object,
            dataset_root: self.objects.root(None)?.clone(), bases: HashMap::new(),
            objects: HashMap::from([((None, data.location().clone()), data)]),
        }, self.row_budget, self.metadata_budget, self.decoded_budget).await?;
        let before = self.rewrite_batch(plan.rows).await?;
        let after = candidate.rewrite_batch(plan.rows).await?;
        if plan.project(&before)? != after {
            return Err(invalid("Observed rewrite differs from the original ordered values or NULLs"));
        }
        let base = self.observed_mutation_manifest(base_receipt).await?;
        let target = candidate.observed_mutation_manifest(candidate_receipt).await?;
        if base.rows != target.rows || target.members.len() != 1
            || target.members[0].relative_path != data_receipt.relative_path {
            return Err(invalid("Observed rewrite differs from the original population or DATA receipt"));
        }
        Ok((base, target, ObservedChange::ChangeColumnType(change.clone())))
    }
}

#[cfg(test)]
#[path = "schema_type_tests.rs"]
mod tests;
