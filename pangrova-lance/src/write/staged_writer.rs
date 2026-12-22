//! Private official Lance 15 physical writer adaptation. The application owns
//! the bounded local spill; the SDK owns only encoding and its Writer SPI.
//! It publishes no provider object and does not claim failure/abort drain
//! evidence. The existing production ABI and writer remain separately gated.
use std::{
    collections::BTreeMap,
    io,
    path::Path,
    pin::Pin,
    task::{Context, Poll},
};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use lance_core::{datatypes::Schema, Error, Result};
use lance_file::{
    version::ConcreteFileVersion,
    versions,
    writer::{FileWriteSummary, FileWriter, FileWriterOptions},
};
use lance_io::{object_writer::WriteResult, traits::Writer};
use tokio::io::AsyncWrite;

use crate::write::physical_stage::{FileStage, LocalStageOutput};
use crate::write::physical_write_metrics::WriteMetrics;
use crate::schema::semantic_schema_v3::SemanticSchemaIdentityV3;

/// The caller is the staging thread; every local write is synchronously
/// completed before returning Ready. The SDK never owns a remote multipart
/// upload or an independent path outside this allocated stage.
struct OfficialStageSink(LocalStageOutput);

impl AsyncWrite for OfficialStageSink {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(self.get_mut().0.write(bytes))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.get_mut().0.flush())
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.get_mut().0.finish().map(|_| ()))
    }
}

#[async_trait]
impl Writer for OfficialStageSink {
    async fn tell(&mut self) -> Result<usize> {
        usize::try_from(self.0.position())
            .map_err(|_| Error::invalid_input("Local stage exceeds SDK offset domain"))
    }

    async fn shutdown(&mut self) -> Result<WriteResult> {
        let size = self.0.finish()?;
        Ok(WriteResult {
            size: usize::try_from(size).map_err(|_| {
                Error::invalid_input("Closed local stage exceeds SDK offset domain")
            })?,
            e_tag: None,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StageState {
    Open,
    Failed,
    Closed(Option<FileWriteSummary>),
}

/// Actual successful encoding facts, still local to this stage. The
/// governing publication authority must independently assign the object
/// location and freeze its provider revision.
pub(crate) struct StagedFileFacts {
    pub(crate) summary: FileWriteSummary,
    pub(crate) format: ConcreteFileVersion,
    pub(crate) semantic_schema: SemanticSchemaIdentityV3,
    pub(crate) content_sha256: [u8; 32],
    pub(crate) field_ids: Vec<i32>,
    pub(crate) column_indices: Vec<i32>,
    pub(crate) metrics: WriteMetrics,
}

/// The SDK's actual ordinary fragment plus the original exact output receipt.
/// A verified file owns metadata only: neither an encoder nor a provider handle.
#[cfg(any(feature = "ordinary-append", feature = "ordinary-create"))]
#[derive(Clone)]
pub(crate) struct VerifiedStagedFile {
    fragment: lance_table::format::Fragment,
    receipt: object_store::ObjectMeta,
    content_sha256: [u8; 32],
}

#[cfg(any(feature = "ordinary-append", feature = "ordinary-create"))]
impl VerifiedStagedFile {
    pub(crate) fn fragment(&self) -> &lance_table::format::Fragment {
        &self.fragment
    }

    pub(crate) fn receipt(&self) -> &object_store::ObjectMeta {
        &self.receipt
    }

    pub(crate) fn content_sha256(&self) -> [u8; 32] {
        self.content_sha256
    }
}

#[cfg(any(feature = "ordinary-append", feature = "ordinary-create"))]
pub(crate) const MAX_ORDINARY_STAGED_FILES: usize = 4096;

#[cfg(any(feature = "ordinary-append", feature = "ordinary-create"))]
impl StagedFileFacts {
    /// Check the ordinary allocated data object against this one sealed
    /// encoding. The existing caller-owned immutable receipt is the only
    /// storage input; no latest lookup or publication is performed.
    async fn verify_allocated_output(
        &self,
        root: &object_store::path::Path,
        allocated_name: &str,
        output: &crate::storage::exact_object::ExactObject,
    ) -> Result<()> {
        use futures::TryStreamExt;
        use sha2::{Digest, Sha256};
        let name = object_store::path::Path::parse(allocated_name)?;
        if name.as_ref() != allocated_name
            || name.parts().count() != 1
            || !allocated_name.ends_with(".lance")
            || output.location() != &root.clone().join("data").join(allocated_name)
            || output.size() != self.summary.size_bytes
        {
            return Err(Error::invalid_input("Output differs from its original allocated stage"));
        }
        let mut stream = output.stream_range(0..output.size(), 64 * 1024).await?;
        let mut digest = Sha256::new();
        while let Some(chunk) = stream.try_next().await? {
            digest.update(chunk);
        }
        if <[u8; 32]>::from(digest.finalize()) != self.content_sha256 {
            return Err(Error::invalid_input("Output bytes differ from the closed SDK stage"));
        }
        Ok(())
    }

    /// Convert the successful sealed encoding into one SDK fragment and
    /// preserve its exact immutable receipt for either CREATE or APPEND.
    pub(crate) async fn verify_data_file(
        &self,
        schema: &Schema,
        format: ConcreteFileVersion,
        root: &object_store::path::Path,
        allocated_name: &str,
        output: &crate::storage::exact_object::ExactObject,
    ) -> Result<VerifiedStagedFile> {
        self.verify_allocated_output(root, allocated_name, output).await?;
        let fragment = self.fragment_after_readback(schema, format, allocated_name, self.content_sha256)?;
        Ok(VerifiedStagedFile {
            fragment,
            receipt: output.original_metadata().clone(),
            content_sha256: self.content_sha256,
        })
    }

    /// The actual original host may supply its independent exact-version
    /// readback measurement. This still uses the sealed official writer's
    /// field map and schema; it is not storage or publication authority.
    pub(crate) fn fragment_after_readback(
        &self,
        schema: &Schema,
        format: ConcreteFileVersion,
        allocated_name: &str,
        observed_sha256: [u8; 32],
    ) -> Result<lance_table::format::Fragment> {
        use lance_table::format::{DataFile, Fragment};
        let name = object_store::path::Path::parse(allocated_name)?;
        if name.as_ref() != allocated_name || name.parts().count() != 1
            || !allocated_name.ends_with(".lance") || self.content_sha256 != observed_sha256
        {
            return Err(Error::invalid_input("Original independently read SDK data differs from the closed file"));
        }
        if self.format != format
            || !self.semantic_schema.matches(&arrow_schema::Schema::from(schema))
        {
            return Err(Error::invalid_input("Closed SDK stage differs from the selected schema or format"));
        }
        let (fields, columns) = versions::data_file_columns(format, schema);
        if fields != self.field_ids || columns != self.column_indices {
            return Err(Error::invalid_input("Closed SDK stage differs from the durable physical field map"));
        }
        let rows = usize::try_from(self.summary.num_rows)
            .map_err(|_| Error::invalid_input("Closed stage row count exceeds the SDK domain"))?;
        if rows == 0 {
            return Err(Error::invalid_input("A completed ordinary data file requires rows"));
        }
        let bytes = std::num::NonZeroU64::new(self.summary.size_bytes)
            .ok_or_else(|| Error::invalid_input("Closed SDK stage has no physical bytes"))?;
        let mut fragment = Fragment::new(0).with_physical_rows(rows);
        fragment.files.push(DataFile::new(allocated_name, fields, columns, format, Some(bytes), None));
        Ok(fragment)
    }
}

/// A private ordinary physical stage; the caller's exact format selects the SDK encoder.
/// Future provider publication and failure joins are independent gates;
/// successful SDK file closure alone cannot establish either.
pub(crate) struct ModernStagedWriter {
    // Drop the SDK writer and its local sink before the temporary stage.
    writer: Option<FileWriter>,
    stage: FileStage,
    format: ConcreteFileVersion,
    schema: SchemaRef,
    field_ids: Vec<i32>,
    column_indices: Vec<i32>,
    facts: Option<StagedFileFacts>,
    metrics: WriteMetrics,
    state: StageState,
}

impl ModernStagedWriter {
    /// The official initial Dataset field identity is shared by every
    /// ordinary initial encoder, regardless of the admitted file version.
    #[cfg(any(feature = "qualification", feature = "official-candidate"))]
    pub(crate) fn initial_dataset_schema(schema: &arrow_schema::Schema) -> Result<Schema> {
        crate::blob::contract::require_managed_dataset_schema(schema).map_err(Error::invalid_input)?;
        let mut lance = Schema::try_from(schema)?;
        lance.try_assign_new_table_field_ids()?;
        Ok(lance)
    }

    pub(crate) fn open(
        parent: &Path,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        schema: SchemaRef,
    ) -> Result<Self> {
        let lance_schema = Schema::try_from(schema.as_ref())?;
        Self::open_with_schema(
            parent,
            spill_bytes,
            writer_cache_bytes,
            ConcreteFileVersion::V2_0,
            schema,
            lance_schema,
        )
    }

    /// Encode the admitted ordinary physical plan selected by the Connector,
    /// without creating an object or publishing any provider receipt.
    #[cfg(feature = "native-read-abi")]
    pub(crate) fn open_for_plan(
        parent: &Path,
        plan: &crate::write::physical_write_plan::PhysicalWritePlan,
    ) -> Result<Self> {
        Self::open(
            parent,
            plan.stage_capacity,
            plan.cache_bytes,
            plan.schema.clone(),
        )
    }

    /// Append must encode the original accepted field IDs, not mint new IDs
    /// from Arrow positions. The supplied Lance schema is owned by the
    /// caller's original snapshot; this method has no catalog admission.
    pub(crate) fn open_for_accepted_schema(
        parent: &Path,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        format: ConcreteFileVersion,
        lance_schema: &Schema,
    ) -> Result<Self> {
        let schema = std::sync::Arc::new(arrow_schema::Schema::from(lance_schema));
        Self::open_with_schema(
            parent,
            spill_bytes,
            writer_cache_bytes,
            format,
            schema,
            lance_schema.clone(),
        )
    }

    fn open_with_schema(
        parent: &Path,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        format: ConcreteFileVersion,
        schema: SchemaRef,
        lance_schema: Schema,
    ) -> Result<Self> {
        if writer_cache_bytes == 0 || writer_cache_bytes > i64::MAX as u64 {
            return Err(Error::invalid_input(
                "Modern physical writer requires an explicit cache bound",
            ));
        }
        // The current ordinary physical route uses its existing V1 schema
        // identity. A new accepted V3 Dataset uses the stable 2.2 grammar;
        // the same SDK writer owns both formats, not custom encoders.
        crate::blob::contract::require_physical_file_schema(schema.as_ref())
            .map_err(Error::invalid_input)?;
        match format {
            ConcreteFileVersion::V2_0 => { crate::read::physical_file::legacy_digest(schema.as_ref())?; }
            ConcreteFileVersion::V2_2 => {}
            _ => return Err(Error::invalid_input("Unsupported ordinary stage format")),
        }
        lance_schema.validate()?;
        let (field_ids, column_indices) = versions::data_file_columns(format, &lance_schema);
        let declared = ordinary_column_map(&field_ids, &column_indices)?;
        if declared.is_empty() {
            return Err(Error::invalid_input(
                "No ordinary physical fields to encode",
            ));
        }
        let stage = FileStage::new(parent, spill_bytes).map_err(Error::invalid_input)?;
        let sink = OfficialStageSink(stage.open_local_output()?);
        let writer = versions::create_writer(
            format,
            Box::new(sink),
            lance_schema,
            FileWriterOptions {
                data_cache_bytes: Some(writer_cache_bytes),
                max_page_bytes: Some(writer_cache_bytes),
                keep_original_array: Some(false),
            },
        )?;
        Ok(Self {
            writer: Some(writer),
            stage,
            format,
            metrics: WriteMetrics::new(schema.fields().len()),
            schema,
            field_ids,
            column_indices,
            facts: None,
            state: StageState::Open,
        })
    }

    /// Adapt only the existing Native physical output representation before
    /// writing an ordinary batch. The accepted Lance field IDs and schema
    /// remain authoritative. The direct SDK write path still requires an
    /// exact schema and does not coerce mismatched numeric values.
    ///
    /// # Safety
    /// The caller supplies a valid Arrow C Data array/schema pair and keeps
    /// the schema alive through this call. The array is consumed exactly once.
    pub(crate) async unsafe fn write_native_c_data(
        &mut self,
        array: &mut arrow_array::ffi::FFI_ArrowArray,
        schema: &arrow_schema::ffi::FFI_ArrowSchema,
    ) -> Result<()> {
        let owned = crate::write::physical_schema::take_native_array(array);
        if self.state != StageState::Open {
            return Err(Error::invalid_input("Modern physical stage is closed or failed"));
        }
        self.state = StageState::Failed;
        let batch = unsafe { crate::write::physical_schema::import_native_rows(owned, schema) }
            .map_err(Error::invalid_input)?;
        self.state = StageState::Open;
        self.write_native_rows(&batch).await
    }

    /// Use the same physical adaptation after the one ordinary C ABI imports
    /// its owned array. No separate interpretation of vector types or metrics.
    pub(crate) async fn write_native_rows(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.state != StageState::Open {
            return Err(Error::invalid_input("Modern physical stage is closed or failed"));
        }
        self.state = StageState::Failed;
        crate::blob::contract::require_physical_file_schema(batch.schema().as_ref())
            .map_err(Error::invalid_input)?;
        let input_bytes = batch.get_array_memory_size() as u64;
        let adapted = crate::write::physical_schema::adapt_batch(
            batch, self.schema.clone(), &mut self.metrics.columnar_conversion_copied_bytes,
        )?;
        self.state = StageState::Open;
        self.write_observed(&adapted, input_bytes).await
    }

    pub(crate) fn metrics(&self) -> &WriteMetrics {
        &self.metrics
    }

    /// Only official successful finish (including an unused empty stage)
    /// has established terminal encoder/sink completion here.
    pub(crate) fn close_completed_stage(&self) -> Result<()> {
        if !matches!(self.state, StageState::Closed(_)) || self.writer.is_some() {
            return Err(Error::invalid_input("Official stage has not completed successfully"));
        }
        self.stage.close().map_err(Error::invalid_input)
    }

    #[cfg(feature = "official-candidate")]
    pub(crate) fn reserved_stage_bytes(&self) -> u64 {
        self.stage.reserved_bytes()
    }

    pub(crate) fn conversion_copied_bytes(&self) -> u64 {
        self.metrics.columnar_conversion_copied_bytes
    }

    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        self.write_observed(batch, batch.get_array_memory_size() as u64).await
    }

    async fn write_observed(&mut self, batch: &RecordBatch, input_bytes: u64) -> Result<()> {
        if self.state != StageState::Open {
            return Err(Error::invalid_input(
                "Modern physical stage is closed or failed",
            ));
        }
        self.state = StageState::Failed;
        if batch.schema() != self.schema {
            return Err(Error::invalid_input(
                "Modern physical batch differs from the selected schema",
            ));
        }
        if batch.num_rows() != 0 {
            self.writer
                .as_mut()
                .ok_or_else(|| Error::invalid_input("Modern physical stage writer is missing"))?
                .write_batch(batch)
                .await?;
        }
        self.metrics.record(batch, input_bytes).map_err(Error::invalid_input)?;
        self.state = StageState::Open;
        Ok(())
    }

    /// Return only a closed nonempty SDK file summary; None is a writer
    /// which never submitted data. An error never produces a staged receipt,
    /// and no failure is represented as a proved SDK/Native drain.
    pub(crate) async fn finish(&mut self) -> Result<Option<FileWriteSummary>> {
        match self.state {
            StageState::Closed(summary) => return Ok(summary),
            StageState::Failed => {
                return Err(Error::invalid_input("Modern physical stage has failed"))
            }
            StageState::Open => {}
        }
        self.state = StageState::Failed;
        let mut writer = self
            .writer
            .take()
            .ok_or_else(|| Error::invalid_input("Modern physical stage writer is missing"))?;
        if self.metrics.rows == 0 {
            // This writer never entered encoding or wrote a payload. No
            // physical file receipt is created for a logical empty result.
            drop(writer);
            self.state = StageState::Closed(None);
            return Ok(None);
        }
        let summary = writer.finish().await?;
        // Bind the persisted field-order map to the actual SDK encoder, not
        // a positional Arrow reconstruction or an unchecked descriptor.
        let actual = writer.field_id_to_column_indices();
        let actual_map = actual.iter().copied().collect::<BTreeMap<_, _>>();
        let declared_map = ordinary_column_map(&self.field_ids, &self.column_indices)?;
        if actual.len() != actual_map.len() || actual_map != declared_map {
            return Err(Error::invalid_input(
                "Official writer field map differs from its declared physical schema",
            ));
        }
        drop(writer);
        if summary.num_rows != self.metrics.rows
            || summary.size_bytes != self.stage.size().map_err(Error::invalid_input)?
            || self.stage.version().map_err(Error::invalid_input)? != self.format.to_standard_footer_numbers()
        {
            return Err(Error::invalid_input(
                "Official closed stage differs from the actual write summary",
            ));
        }
        self.facts = Some(StagedFileFacts {
            summary,
            format: self.format,
            semantic_schema: SemanticSchemaIdentityV3::from_arrow(self.schema.as_ref()),
            content_sha256: self.stage.closed_local_digest()?,
            field_ids: std::mem::take(&mut self.field_ids),
            column_indices: std::mem::take(&mut self.column_indices),
            metrics: self.metrics.clone(),
        });
        self.state = StageState::Closed(Some(summary));
        Ok(Some(summary))
    }

    /// Empty creation is an actual successfully completed SDK stage, not an
    /// unfinished stage for which no facts happen to exist.
    pub(crate) fn completed_facts(&self) -> Result<Option<&StagedFileFacts>> {
        match self.state {
            StageState::Closed(None) => Ok(None),
            StageState::Closed(Some(_)) => self.closed_facts().map(Some),
            _ => Err(Error::invalid_input("Official stage has not completed")),
        }
    }

    /// A failed stage has no completed encoding, so its private spill is removed once the
    /// local handle is dropped. No object was ever published for this attempt.
    pub(crate) fn abort_failed_stage(&mut self) -> Result<()> {
        self.writer = None;
        self.stage.close().map_err(Error::invalid_input)
    }

    pub(crate) fn closed_facts(&self) -> Result<&StagedFileFacts> {
        self.facts.as_ref().ok_or_else(|| {
            Error::invalid_input("Modern physical stage has no closed encoding facts")
        })
    }

    /// Move an actually closed nonempty encoder's two retained components
    /// into the original private ordinary file owner. The finished encoder,
    /// duplicate schema and metrics can then drop immediately. Any other
    /// state returns the exact untouched owner, never losing its cleanup.
    #[cfg(feature = "official-candidate")]
    pub(crate) fn into_completed_local_file(self)
        -> std::result::Result<(FileStage, StagedFileFacts), Box<Self>> {
        match self {
            Self { writer: None, state: StageState::Closed(Some(_)), stage,
                facts: Some(facts), .. } => Ok((stage, facts)),
            owner => Err(Box::new(owner)),
        }
    }

    pub(crate) fn closed_stage(&self) -> Result<&FileStage> {
        if matches!(self.state, StageState::Closed(Some(_))) {
            Ok(&self.stage)
        } else {
            Err(Error::invalid_input(
                "Modern physical stage has no closed nonempty file",
            ))
        }
    }
}

pub(crate) fn ordinary_column_map(fields: &[i32], columns: &[i32]) -> Result<BTreeMap<u32, u32>> {
    if fields.len() != columns.len() {
        return Err(Error::invalid_input(
            "Ordinary physical field map is incomplete",
        ));
    }
    let mut map = BTreeMap::new();
    for (&field, &column) in fields.iter().zip(columns) {
        let field = u32::try_from(field)
            .map_err(|_| Error::invalid_input("Ordinary writer requires stable field IDs"))?;
        let column = u32::try_from(column)
            .map_err(|_| Error::invalid_input("Ordinary writer requires physical columns"))?;
        if map.insert(field, column).is_some() {
            return Err(Error::invalid_input("Ordinary physical field IDs repeat"));
        }
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use futures::TryStreamExt;
    use object_store::{local::LocalFileSystem, ObjectStore};
    use std::sync::Arc;

    #[cfg(feature = "native-read-abi")]
    #[test]
    fn canonical_physical_plan_stages_with_the_official_sdk() {
        use crate::canonical::pangrova::protocol::v2::{
            CatalogExecutionBinding, ExecutionOwnerIdentity, FileFormat, LogicalType,
            PhysicalFileAllocation, PhysicalFileWriteBinding, PhysicalWriteColumn,
            PhysicalWritePolicy, TaskAttemptId,
        };
        use crate::write::physical_write_plan::{checksum, PhysicalWritePlan};
        use crate::write::write_identity::hex_digest;
        use crate::storage::execution_context::StorageContext;
        use prost::Message;
        use sha2::{Digest, Sha256};
        use std::collections::HashMap;

        let parent = std::env::temp_dir().join(format!("pangrova-physical-plan-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&parent).unwrap();
        struct Temp(std::path::PathBuf);
        impl Drop for Temp { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }
        let _cleanup = Temp(parent.clone());
        let attempt = TaskAttemptId {
            query_or_job_id: "ordinary-query".into(), task_id: "ordinary-task".into(),
            plan_epoch: 1, fencing_token: 1, control_epoch: 1,
            execution_owner: Some(ExecutionOwnerIdentity {
                owner_id: "leader".into(), owner_incarnation: "incarnation".into(), fencing_token: 1,
            }),
            ..Default::default()
        };
        let suffix = format!("attempt-{}", hex_digest(&Sha256::digest(attempt.encode_to_vec())));
        let file_name = format!("part.{suffix}.lance");
        let prefix = parent.to_str().unwrap().to_string();
        let uri = format!("{prefix}/{file_name}");
        let storage = StorageContext::test_local(&uri);
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false).with_metadata(
                HashMap::from([("PARQUET:field_id".into(), "17".into())])),
        ]));
        let mut ipc = Vec::new();
        {
            let mut stream = arrow_ipc::writer::StreamWriter::try_new(&mut ipc, schema.as_ref()).unwrap();
            stream.finish().unwrap();
        }
        let allocation = PhysicalFileAllocation {
            opaque_location: uri.clone(), file_name, restored_max_sequence: -1,
            task_attempt: Some(attempt.clone()), file_source: "APPEND".into(),
            ..Default::default()
        };
        let policy = PhysicalWritePolicy {
            write_mode: "INSERT".into(), bucket_count: 1, writer_buffer_hint_bytes: 64 << 10,
            options: [("file.format".into(), "lance".into())].into_iter().collect(),
            ..Default::default()
        };
        let mut binding = PhysicalFileWriteBinding {
            catalog: Some(CatalogExecutionBinding::default()),
            write_id: "ordinary-write".into(), generation: "ordinary-generation".into(),
            base_snapshot_id: 1, schema_id: 1, file_format: FileFormat::Lance as i32,
            physical_schema_checksum: Some(checksum(&Sha256::digest(&ipc))), physical_schema: ipc,
            columns: vec![PhysicalWriteColumn {
                field_id: 17, name: "id".into(), logical_type: Some(LogicalType {
                    canonical_sql: "BIGINT".into(), ..Default::default()
                }), nullable: false,
            }],
            files: vec![allocation], policy: Some(policy), allocation_prefix: prefix.clone(),
            attempt_prefix: format!("{prefix}/{suffix}"), ..Default::default()
        };
        let policy = binding.policy.as_mut().unwrap();
        policy.declaration_checksum = Some(checksum(&Sha256::digest(policy.encode_to_vec())));
        let allocation = &mut binding.files[0];
        allocation.allocation_checksum = Some(checksum(&Sha256::digest(allocation.encode_to_vec())));
        let plan = PhysicalWritePlan::decode(
            &storage, &binding.encode_to_vec(), attempt.clone(), "tenant", 2 << 20, 1 << 20,
        ).unwrap();
        assert_eq!(plan.binding, binding);
        assert_eq!(plan.attempt, attempt);
        assert_eq!(plan.schema, schema);
        assert_eq!(plan.stage_capacity, 1 << 20);

        storage.runtime().block_on(async {
            let mut writer = ModernStagedWriter::open_for_plan(&parent, &plan).unwrap();
            let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![10, 20, 30]))]).unwrap();
            writer.write(&batch).await.unwrap();
            let closed = writer.finish().await.unwrap().unwrap();
            assert_eq!(closed.num_rows, 3);
            assert_eq!(writer.closed_facts().unwrap().metrics.null_counts, [0]);
            assert!(!std::path::Path::new(&uri).exists(), "encoding is not object publication");
            let stage = writer.closed_stage().unwrap();
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let observed = crate::table::control_metadata::observe(store.as_ref(), stage.object(), None)
                .await.unwrap();
            let exact = crate::storage::exact_object::ExactObject::new(store, observed, 1 << 20).unwrap();
            let reader = crate::read::physical_file::open_exact_file(
                exact, ConcreteFileVersion::V2_0, 3,
                Some(crate::read::physical_file::legacy_digest(plan.schema.as_ref()).unwrap()),
                crate::read::physical_file::METADATA_BUDGET,
            ).await.unwrap();
            let batches = crate::read::physical_file::read_projected(&reader, &["id"], 0..3, 2)
                .await.unwrap().try_collect::<Vec<_>>().await.unwrap();
            let values = batches.iter().flat_map(|batch| {
                batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied()
            }).collect::<Vec<_>>();
            assert_eq!(values, [10, 20, 30]);

            // The ordinary exact allocation now owns the real SDK writer
            // and the actual immutable provider call (local official SDK).
            use crate::write::physical_writer::AllocatedPhysicalWriter;
            use crate::canonical::pangrova::protocol::v2::PhysicalFileWriteFragment;
            use crate::storage::payload::OwnedPayload;
            use std::sync::atomic::Ordering;
            let mut allocated = AllocatedPhysicalWriter::open(
                storage.clone(), &binding.encode_to_vec(), attempt.clone(), "tenant",
                crate::write::physical_write_plan::StageConfig {
                    directory: &parent, spill_bytes: 2 << 20, object_write_bytes: 1 << 20,
                },
            ).await.unwrap();
            let incoming = arrow_array::StructArray::from(batch.clone());
            let (mut array, format) = arrow_array::ffi::to_ffi(&incoming.to_data()).unwrap();
            drop(incoming);
            let imported = unsafe { crate::write::physical_schema::import_native_rows(
                crate::write::physical_schema::take_native_array(&mut array), &format,
            ) }.unwrap();
            assert!(array.is_released());
            allocated.write(imported).await.unwrap();
            let size = allocated.finish_stage().await.unwrap();
            assert!(size > 0 && !std::path::Path::new(&uri).exists());
            let (payload, released) = native_payload(size);
            let wire = allocated.publish(unsafe { OwnedPayload::take(payload) }.unwrap()).await.unwrap();
            let fragment = PhysicalFileWriteFragment::decode(wire.as_slice()).unwrap();
            assert_eq!(released.load(Ordering::Acquire), 1);
            assert_eq!(fragment.task_attempt, Some(attempt.clone()));
            assert_eq!(fragment.input_rows, 3);
            assert!(fragment.input_bytes > 0);
            assert_eq!(fragment.files.len(), 1);
            let receipt = &fragment.files[0];
            assert_eq!(receipt.allocation.as_ref(), Some(&binding.files[0]));
            assert_eq!(receipt.physical_rows, 3);
            assert_eq!(receipt.size_bytes, size);
            assert_eq!((receipt.min_sequence, receipt.max_sequence), (0, 2));
            assert_eq!((receipt.encoding_major, receipt.encoding_minor), (0, 3));
            assert_eq!(receipt.columns[0].null_count, Some(0));
            let actual = std::fs::read(&uri).unwrap();
            assert_eq!(receipt.object_checksum, Some(checksum(&Sha256::digest(&actual))));
            allocated.drain().await.unwrap();
            assert!(allocated.can_destroy());
            assert_eq!(allocated.resource_usage().columnar_conversion_copied_bytes, 0);

            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let path = object_store::path::Path::from_absolute_path(&uri).unwrap();
            let observed = crate::table::control_metadata::observe(store.as_ref(), &path, None).await.unwrap();
            let final_object = crate::storage::exact_object::ExactObject::new(store, observed, 1 << 20).unwrap();
            let reader = crate::read::physical_file::open_exact_file(
                final_object, ConcreteFileVersion::V2_0, 3,
                Some(crate::read::physical_file::legacy_digest(plan.schema.as_ref()).unwrap()),
                crate::read::physical_file::METADATA_BUDGET,
            ).await.unwrap();
            let read = crate::read::physical_file::read_projected(&reader, &["id"], 0..3, 2)
                .await.unwrap().try_collect::<Vec<_>>().await.unwrap();
            let values = read.iter().flat_map(|b| {
                b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied()
            }).collect::<Vec<_>>();
            assert_eq!(values, [10, 20, 30]);

            let mut empty = AllocatedPhysicalWriter::open(
                storage.clone(), &binding.encode_to_vec(), attempt.clone(), "tenant",
                crate::write::physical_write_plan::StageConfig {
                    directory: &parent, spill_bytes: 2 << 20, object_write_bytes: 1 << 20,
                },
            ).await.unwrap();
            assert_eq!(empty.finish_stage().await.unwrap(), 0);
            let no_file = PhysicalFileWriteFragment::decode(empty.empty_fragment().unwrap().as_slice()).unwrap();
            assert!(no_file.files.is_empty() && no_file.input_rows == 0);
            empty.drain().await.unwrap();
            assert!(empty.can_destroy());
        });
        verify_physical_writer_abi(&parent, &binding, &attempt, plan.schema.clone());
    }

    #[cfg(feature = "native-read-abi")]
    fn native_payload(size: u64) -> (crate::storage::payload::NativePayload, Arc<std::sync::atomic::AtomicUsize>) {
        use std::{ffi::c_void, sync::atomic::{AtomicUsize, Ordering}};
        use crate::storage::payload::NativePayload;
        struct PayloadOwner { bytes: Vec<u8>, released: Arc<AtomicUsize> }
        unsafe extern "C" fn release(owner: *mut c_void) {
            let owner = unsafe { Box::from_raw(owner.cast::<PayloadOwner>()) };
            owner.released.fetch_add(1, Ordering::AcqRel);
        }
        let released = Arc::new(AtomicUsize::new(0));
        let mut owner = Box::new(PayloadOwner {
            bytes: vec![0; usize::try_from(size).unwrap()], released: released.clone(),
        });
        let data = owner.bytes.as_mut_ptr();
        let len = owner.bytes.len();
        (NativePayload { data, len, owner: Box::into_raw(owner).cast(), release: Some(release) }, released)
    }

    #[cfg(feature = "native-read-abi")]
    fn allocated_test_binding(
        original: &crate::canonical::pangrova::protocol::v2::PhysicalFileWriteBinding,
        attempt: &crate::canonical::pangrova::protocol::v2::TaskAttemptId,
        directory: &Path, name: &str,
    ) -> crate::canonical::pangrova::protocol::v2::PhysicalFileWriteBinding {
        use crate::write::physical_write_plan::checksum;
        use crate::write::write_identity::hex_digest;
        use prost::Message;
        use sha2::{Digest, Sha256};
        let mut binding = original.clone();
        let suffix = format!("attempt-{}", hex_digest(&Sha256::digest(attempt.encode_to_vec())));
        binding.allocation_prefix = directory.to_str().unwrap().to_owned();
        binding.attempt_prefix = format!("{}/{suffix}", binding.allocation_prefix);
        let allocation = &mut binding.files[0];
        allocation.file_name = format!("{name}.{suffix}.lance");
        allocation.opaque_location = format!("{}/{}", binding.allocation_prefix, allocation.file_name);
        allocation.allocation_checksum = None;
        allocation.allocation_checksum = Some(checksum(&Sha256::digest(allocation.encode_to_vec())));
        binding
    }

    #[cfg(feature = "native-read-abi")]
    fn storage_bytes(
        binding: &crate::canonical::pangrova::protocol::v2::PhysicalFileWriteBinding,
        directory: &Path,
    ) -> Vec<u8> {
        use crate::canonical::pangrova::protocol::v2::ObjectStoreExecutionBinding;
        use prost::Message;
        ObjectStoreExecutionBinding {
            catalog: binding.catalog.clone(),
            tenant_id: "tenant".into(),
            warehouse_uri: directory.to_str().unwrap().into(),
            ..Default::default()
        }.encode_to_vec()
    }

    #[cfg(feature = "native-read-abi")]
    fn verify_physical_writer_abi(
        parent: &Path,
        original: &crate::canonical::pangrova::protocol::v2::PhysicalFileWriteBinding,
        attempt: &crate::canonical::pangrova::protocol::v2::TaskAttemptId,
        schema: SchemaRef,
    ) {
        use crate::canonical::pangrova::protocol::v2::PhysicalFileWriteFragment;
        use crate::ffi::storage::{lance_ffi_buffer_free, lance_ffi_storage_open, lance_ffi_storage_close, LanceCBuffer};
        use crate::ffi::physical_writer::*;
        use crate::write::physical_write_plan::checksum;
        use crate::write::write_identity::hex_digest;
        use crate::write::write_drain::LanceCWriteDrainEvidence;
        use prost::Message;
        use sha2::{Digest, Sha256};
        use std::{ffi::CString, sync::atomic::Ordering};

        let storage_wire = storage_bytes(original, parent);
        let storage = unsafe { lance_ffi_storage_open(storage_wire.as_ptr(), storage_wire.len()) };
        assert!(!storage.is_null());
        let tenant = CString::new("tenant").unwrap();
        let spill = CString::new(parent.to_str().unwrap()).unwrap();
        let attempt_bytes = attempt.encode_to_vec();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![10, 20, 30]))]).unwrap();
        for (name, publish) in [("c-api", true), ("graceful-cancel", false)] {
            let binding = allocated_test_binding(original, attempt, parent, name);
            let wire = binding.encode_to_vec();
            let path = &binding.files[0].opaque_location;
            let options = LanceCPhysicalWriterOptions {
                binding: wire.as_ptr(), binding_len: wire.len(),
                task_attempt: attempt_bytes.as_ptr(), task_attempt_len: attempt_bytes.len(),
                tenant_id: tenant.as_ptr(), spill_directory: spill.as_ptr(),
                spill_bytes: 2 << 20, object_write_bytes: 1 << 20,
            };
            let writer = lance_ffi_physical_writer_open(storage, &options);
            assert!(!writer.is_null());
            let row = arrow_array::StructArray::from(batch.clone());
            let (mut array, schema) = arrow_array::ffi::to_ffi(&row.to_data()).unwrap();
            drop(row);
            assert_eq!(lance_ffi_physical_writer_write_batch(writer, &mut array, &schema), 0);
            assert!(array.is_released());
            assert!(!std::path::Path::new(path).exists());
            if publish {
                let mut size = 0;
                assert_eq!(lance_ffi_physical_writer_finish_stage(writer, &mut size), 0);
                let (payload, released) = native_payload(size);
                let mut result = LanceCBuffer::empty();
                assert_eq!(lance_ffi_physical_writer_publish(writer, payload, &mut result), 0);
                let fragment = PhysicalFileWriteFragment::decode(unsafe {
                    std::slice::from_raw_parts(result.data, result.len)
                }).unwrap();
                unsafe { lance_ffi_buffer_free(result); }
                assert_eq!(released.load(Ordering::Acquire), 1);
                assert_eq!(fragment.files[0].allocation.as_ref(), Some(&binding.files[0]));
                assert_eq!(fragment.files[0].size_bytes, size);
                assert_eq!(fragment.files[0].physical_rows, 3);
                let actual = std::fs::read(path).unwrap();
                assert_eq!(fragment.files[0].object_checksum.as_ref().unwrap().digest,
                    Sha256::digest(&actual).as_slice());
            }
            let mut evidence = LanceCWriteDrainEvidence::default();
            assert_eq!(lance_ffi_physical_writer_drain(writer, &mut evidence), 0);
            assert_eq!((evidence.encoders_and_uploads_joined, evidence.private_stage_cleaned, evidence.staging_publication),
                (1, 1, 2));
            assert_eq!(lance_ffi_physical_writer_destroy(writer), 0);
            assert_eq!(std::path::Path::new(path).exists(), publish);
        }
        unsafe { lance_ffi_storage_close(storage); }
        if let Some(root) = std::env::var_os("PANGROVA_LANCE_MODERN_WRITE_ABI_FIXTURE_ROOT") {
            let root = std::path::PathBuf::from(root);
            if std::env::var_os("PANGROVA_LANCE_MODERN_WRITE_ABI_VERIFY").is_some() {
                verify_linked_physical_result(&root);
                return;
            }
            std::fs::create_dir_all(&root).unwrap();
            let binding = allocated_test_binding(original, attempt, &root, "cpp");
            std::fs::write(root.join("storage.pb"), storage_bytes(&binding, &root)).unwrap();
            std::fs::write(root.join("write.pb"), binding.encode_to_vec()).unwrap();
            std::fs::write(root.join("attempt.pb"), attempt_bytes).unwrap();
            std::fs::write(root.join("object-path.txt"), &binding.files[0].opaque_location).unwrap();
            // The linked C++ probe additionally exercises the ordinary local
            // managed Dataset encoder. This is an isolated positive encoder
            // fixture, not a provider authorization or durable host receipt.
            use crate::canonical::pangrova::protocol::v2::{LanceWriteBinding, LanceWriteOperation,
                OrdinaryDatasetFileIssuance};
            let ordinary_schema = ArrowSchema::new(vec![Field::new("id", DataType::Int64, false)]);
            let schema_fence = crate::schema::physical_schema_identity::try_fingerprint(&ordinary_schema).unwrap();
            let suffix = format!("attempt-{}", hex_digest(&Sha256::digest(attempt.encode_to_vec())));
            let dataset = "oss://fixture-bucket/ordinary/data-table.lance";
            let ordinary = LanceWriteBinding {
                dataset_uri: dataset.into(),
                operation: LanceWriteOperation::Create as i32,
                expected_read_version: 0,
                schema_fence_sha256: Some(checksum(&schema_fence)),
                write_id: "ordinary-encoder-fixture".into(),
                generation: "ordinary-generation".into(),
                allocation_staging_prefix: "_pangrova/transactions/ordinary-encoder-fixture".into(),
                transaction_staging_prefix: format!("_pangrova/transactions/ordinary-encoder-fixture/{suffix}"),
                catalog: original.catalog.clone(),
                write_column_names: vec!["id".into()],
                ordinary_file: Some(OrdinaryDatasetFileIssuance {
                    maximum_file_bytes: 1 << 20,
                    maximum_transaction_bytes: 1 << 20,
                    writer_cache_bytes: 1 << 19,
                    task_attempt: Some(attempt.clone()),
                    data_uri: format!("{dataset}/data/{suffix}.lance"),
                    base_manifest: None, maximum_files: 0, data_uris: vec![],
                }),
                ..Default::default()
            };
            std::fs::write(root.join("ordinary-file.pb"), ordinary.encode_to_vec()).unwrap();
        }
    }

    #[cfg(feature = "native-read-abi")]
    fn verify_linked_physical_result(root: &Path) {
        use crate::canonical::pangrova::protocol::v2::{PhysicalFileWriteBinding, PhysicalFileWriteFragment};
        use crate::write::physical_write_plan::checksum;
        use prost::Message;
        use sha2::{Digest, Sha256};
        let binding = PhysicalFileWriteBinding::decode(std::fs::read(root.join("write.pb")).unwrap().as_slice()).unwrap();
        let fragment = PhysicalFileWriteFragment::decode(std::fs::read(root.join("receipt.pb")).unwrap().as_slice()).unwrap();
        assert_eq!(fragment.input_rows, 3);
        let receipt = &fragment.files[0];
        assert_eq!(receipt.allocation.as_ref(), Some(&binding.files[0]));
        let actual = std::fs::read(&binding.files[0].opaque_location).unwrap();
        assert_eq!(receipt.size_bytes, actual.len() as u64);
        assert_eq!(receipt.object_checksum, Some(checksum(&Sha256::digest(&actual))));
        let stage_path = root.join("ordinary-stage.lance");
        let actual_stage = std::fs::read(&stage_path).unwrap();
        assert_eq!(std::fs::read(root.join("ordinary-stage.sha256")).unwrap(),
            Sha256::digest(&actual_stage).as_slice());
        let schema = arrow_ipc::reader::StreamReader::try_new(
            std::io::Cursor::new(&binding.physical_schema), None,
        ).unwrap().schema();
        crate::ffi::reader::runtime().unwrap().block_on(async {
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let path = object_store::path::Path::from_absolute_path(&binding.files[0].opaque_location).unwrap();
            let observed = crate::table::control_metadata::observe(store.as_ref(), &path, None).await.unwrap();
            let object = crate::storage::exact_object::ExactObject::new(store, observed, 1 << 20).unwrap();
            let reader = crate::read::physical_file::open_exact_file(
                object, ConcreteFileVersion::V2_0, 3,
                Some(crate::read::physical_file::legacy_digest(schema.as_ref()).unwrap()),
                crate::read::physical_file::METADATA_BUDGET,
            ).await.unwrap();
            let batches = crate::read::physical_file::read_projected(&reader, &["id"], 0..3, 2)
                .await.unwrap().try_collect::<Vec<_>>().await.unwrap();
            let values = batches.iter().flat_map(|b| {
                b.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied()
            }).collect::<Vec<_>>();
            assert_eq!(values, [101, 202, 303]);

            let stage_path = object_store::path::Path::from_absolute_path(&stage_path).unwrap();
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let observed = crate::table::control_metadata::observe(store.as_ref(), &stage_path, None).await.unwrap();
            let object = crate::storage::exact_object::ExactObject::new(store, observed, 1 << 20).unwrap();
            let ordinary_schema = ArrowSchema::new(vec![Field::new("id", DataType::Int64, false)]);
            let reader = crate::read::physical_file::open_exact_file(
                object, ConcreteFileVersion::V2_0, 3,
                Some(crate::read::physical_file::legacy_digest(&ordinary_schema).unwrap()),
                crate::read::physical_file::METADATA_BUDGET,
            ).await.unwrap();
            let batches = crate::read::physical_file::read_projected(&reader, &["id"], 0..3, 2)
                .await.unwrap().try_collect::<Vec<_>>().await.unwrap();
            let values = batches.iter().flat_map(|batch| {
                batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().iter().copied()
            }).collect::<Vec<_>>();
            assert_eq!(values, [101, 202, 303]);
        });
    }

    #[test]
    fn official_staged_writer_keeps_nonpositional_dataset_field_ids() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let arrow = Arc::new(ArrowSchema::new(vec![
                Field::new("key", DataType::Int64, false),
                Field::new("label", DataType::Utf8, true),
            ]));
            let mut durable = Schema::try_from(arrow.as_ref()).unwrap();
            durable.fields[0].id = 7;
            durable.fields[1].id = 42;
            let batch = RecordBatch::try_new(
                arrow.clone(),
                vec![
                    Arc::new(Int64Array::from(vec![71, 72])),
                    Arc::new(StringArray::from(vec![Some("seventy-one"), None])),
                ],
            )
            .unwrap();
            let mut writer = ModernStagedWriter::open_for_accepted_schema(
                &std::env::temp_dir(),
                1_048_576,
                65_536,
                ConcreteFileVersion::V2_0,
                &durable,
            )
            .unwrap();
            writer.write(&batch).await.unwrap();
            let summary = writer.finish().await.unwrap().unwrap();
            let facts = writer.closed_facts().unwrap();
            assert_eq!(facts.summary, summary);
            assert_eq!(facts.field_ids, vec![7, 42]);
            assert_eq!(facts.column_indices, vec![0, 1]);

            let stage = writer.closed_stage().unwrap();
            let mut actual = vec![0; summary.size_bytes as usize];
            assert_eq!(stage.load(&mut actual).unwrap(), facts.content_sha256);
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let observed = crate::table::control_metadata::observe(store.as_ref(), stage.object(), None)
                .await
                .unwrap();
            let exact = crate::storage::exact_object::ExactObject::new(store, observed, 1_048_576).unwrap();
            let reader = crate::read::physical_file::open_exact_file(
                exact,
                ConcreteFileVersion::V2_0,
                2,
                Some(crate::read::physical_file::legacy_digest(arrow.as_ref()).unwrap()),
                crate::read::physical_file::METADATA_BUDGET,
            )
            .await
            .unwrap();
            assert_eq!(
                reader
                    .schema()
                    .fields
                    .iter()
                    .map(|field| field.id)
                    .collect::<Vec<_>>(),
                facts.field_ids
            );
            let mut decoded =
                crate::read::physical_file::read_projected(&reader, &["key", "label"], 0..2, 2)
                    .await
                    .unwrap();
            assert_eq!(decoded.try_next().await.unwrap().unwrap(), batch);
            assert!(decoded.try_next().await.unwrap().is_none());
        });
    }

    #[test]
    fn native_nullable_vectors_reopen_from_the_official_staged_file() {
        use arrow_array::{ffi, types::Float64Type, FixedSizeListArray, Float64Array, ListArray, StructArray};

        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let dim = 2;
            let child = Arc::new(Field::new("item", DataType::Float64, true));
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("embedding", DataType::FixedSizeList(child, dim), true),
            ]));
            let value = |i: usize| i as f64 + 0.0000000001;
            let vectors = ListArray::from_iter_primitive::<Float64Type, _, _>(
                (0..4096).map(|i| if (1024..3072).contains(&i) { None }
                    else { Some(vec![Some(value(i)), None]) }),
            );
            let source = Arc::new(ArrowSchema::new(vec![
                Field::new("embedding", vectors.data_type().clone(), true),
            ]));
            let ordinary = RecordBatch::try_new(source, vec![Arc::new(vectors)]).unwrap();
            let row = StructArray::from(ordinary);
            let (mut array, format) = ffi::to_ffi(&row.to_data()).unwrap();
            drop(row);
            let mut writer = ModernStagedWriter::open(&std::env::temp_dir(), 4 << 20, 64 << 10, schema.clone()).unwrap();
            unsafe { writer.write_native_c_data(&mut array, &format).await }.unwrap();
            assert!(array.is_released());
            assert!(writer.conversion_copied_bytes() >= 4096 * dim as u64 * 8);
            let facts = writer.finish().await.unwrap().unwrap();
            assert_eq!(facts.num_rows, 4096);
            let metrics = &writer.closed_facts().unwrap().metrics;
            assert_eq!(metrics.rows, 4096);
            assert!(metrics.input_bytes >= 2048 * dim as u64 * 8);
            assert_eq!(metrics.null_counts, [2048]);
            assert_eq!(metrics.columnar_conversion_copied_bytes, writer.conversion_copied_bytes());
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let meta = crate::table::control_metadata::observe(store.as_ref(), writer.closed_stage().unwrap().object(), None).await.unwrap();
            let exact = crate::storage::exact_object::ExactObject::new(store, meta, 1 << 20).unwrap();
            let reader = crate::read::physical_file::open_exact_file(exact, ConcreteFileVersion::V2_0, 4096,
                Some(crate::read::physical_file::legacy_digest(schema.as_ref()).unwrap()), crate::read::physical_file::METADATA_BUDGET,
            ).await.unwrap();
            let mut stream = crate::read::physical_file::read_projected(&reader, &["embedding"], 0..4096, 257).await.unwrap();
            let mut seen = 0;
            while let Some(batch) = stream.try_next().await.unwrap() {
                let column = batch.column(0).as_any().downcast_ref::<FixedSizeListArray>().unwrap();
                for row in 0..column.len() {
                    assert_eq!(column.is_null(row), (1024..3072).contains(&seen));
                    if column.is_valid(row) {
                        let child = column.value(row);
                        let doubles = child.as_any().downcast_ref::<Float64Array>().unwrap();
                        assert_eq!(doubles.value(0), value(seen));
                        assert!(doubles.is_null(1));
                    }
                    seen += 1;
                }
            }
            assert_eq!(seen, 4096);
        });
    }

    #[test]
    fn sealed_sdk_file_transfers_through_bounded_scratch_and_reopens() {
        use std::io::Write;

        struct CountingFile {
            file: std::fs::File,
            calls: usize,
            max_write: usize,
            bytes: u64,
        }
        impl Write for CountingFile {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                let written = self.file.write(bytes)?;
                self.calls += 1;
                self.max_write = self.max_write.max(bytes.len());
                self.bytes += written as u64;
                Ok(written)
            }
            fn flush(&mut self) -> io::Result<()> { self.file.flush() }
        }

        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let schema = Arc::new(ArrowSchema::new(vec![Field::new("key", DataType::Int64, false)]));
            let mut writer = ModernStagedWriter::open(
                &std::env::temp_dir(), 8 << 20, 64 << 10, schema.clone(),
            ).unwrap();
            // The input and output sides both stay bounded regardless of the
            // size of the encoded file. Generate independent ordinary values
            // rather than a run which the encoder can compress to one page.
            let mut state = 17u64;
            let mut last = 0;
            let rows = 32 * 4096;
            for _ in 0..32 {
                let column = Int64Array::from_iter_values((0..4096).map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    last = state as i64;
                    last
                }));
                writer.write(&RecordBatch::try_new(schema.clone(), vec![Arc::new(column)]).unwrap()).await.unwrap();
            }
            let summary = writer.finish().await.unwrap().unwrap();
            assert_eq!(summary.num_rows, rows);
            assert!(summary.size_bytes > 512 << 10);

            let local = LocalFileSystem::new();
            let target = FileStage::new(&std::env::temp_dir(), 8 << 20).unwrap();
            let mut sink = CountingFile {
                file: std::fs::File::create_new(local.path_to_filesystem(target.object()).unwrap()).unwrap(),
                calls: 0, max_write: 0, bytes: 0,
            };
            let mut scratch = [0; 4093]; // deliberately not aligned to a file page
            writer.closed_stage().unwrap().transfer_into(&mut sink, &mut scratch).unwrap();
            sink.flush().unwrap();
            assert_eq!(sink.bytes, summary.size_bytes);
            assert_eq!(sink.max_write, scratch.len());
            assert!(sink.calls > 128);
            drop(sink);
            drop(writer); // reopen the independent destination, not its source

            let store: Arc<dyn ObjectStore> = Arc::new(local);
            let meta = crate::table::control_metadata::observe(store.as_ref(), target.object(), None).await.unwrap();
            let exact = crate::storage::exact_object::ExactObject::new(store, meta, 1 << 20).unwrap();
            let reader = crate::read::physical_file::open_exact_file(
                exact, ConcreteFileVersion::V2_0, rows, Some(crate::read::physical_file::legacy_digest(schema.as_ref()).unwrap()),
                crate::read::physical_file::METADATA_BUDGET,
            ).await.unwrap();
            let mut batches = crate::read::physical_file::read_projected(&reader, &["key"], rows - 1..rows, 1).await.unwrap();
            let batch = batches.try_next().await.unwrap().unwrap();
            assert_eq!(batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), last);
            assert!(batches.try_next().await.unwrap().is_none());
        });
    }

    #[test]
    fn official_staged_writer_round_trips_real_ordinary_file_with_exact_summary() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let schema = Arc::new(ArrowSchema::new(vec![
                Field::new("key", DataType::Int64, false),
                Field::new("label", DataType::Utf8, true),
            ]));
            let batch = |keys: Vec<i64>, labels: Vec<Option<&str>>| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from(keys)),
                        Arc::new(StringArray::from(labels)),
                    ],
                )
                .unwrap()
            };
            let first = batch(vec![1, 2], vec![Some("one"), None]);
            let second = batch(vec![3], vec![Some("three")]);
            let mut writer =
                ModernStagedWriter::open(&std::env::temp_dir(), 1_048_576, 65_536, schema.clone())
                    .unwrap();
            let mut empty =
                ModernStagedWriter::open(&std::env::temp_dir(), 1_048_576, 65_536, schema.clone())
                    .unwrap();
            assert_eq!(empty.finish().await.unwrap(), None);
            assert_eq!(empty.finish().await.unwrap(), None);
            writer.write(&first).await.unwrap();
            writer.write(&second).await.unwrap();
            let summary = writer.finish().await.unwrap().unwrap();
            assert_eq!(summary.num_rows, 3);
            assert_eq!(writer.finish().await.unwrap(), Some(summary));
            let stage = writer.closed_stage().unwrap();
            assert_eq!(stage.size().unwrap(), summary.size_bytes);
            assert_eq!(stage.version().unwrap(), (0, 3));
            let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
            let observed = crate::table::control_metadata::observe(store.as_ref(), stage.object(), None)
                .await
                .unwrap();
            let exact = crate::storage::exact_object::ExactObject::new(store, observed, 1_048_576).unwrap();
            let reader = crate::read::physical_file::open_exact_file(
                exact,
                ConcreteFileVersion::V2_0,
                3,
                Some(crate::read::physical_file::legacy_digest(schema.as_ref()).unwrap()),
                crate::read::physical_file::METADATA_BUDGET,
            )
            .await
            .unwrap();
            let mut batches =
                crate::read::physical_file::read_projected(&reader, &["key", "label"], 0..3, 2)
                    .await
                    .unwrap();
            let mut keys = Vec::new();
            let mut labels = Vec::new();
            while let Some(batch) = batches.try_next().await.unwrap() {
                let key = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let label = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    keys.push(key.value(row));
                    labels.push((!label.is_null(row)).then(|| label.value(row).to_owned()));
                }
            }
            assert_eq!(keys, vec![1, 2, 3]);
            assert_eq!(
                labels,
                vec![Some("one".to_owned()), None, Some("three".to_owned())]
            );
        });
    }
}
