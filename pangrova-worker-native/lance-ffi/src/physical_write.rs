//! One physical FileWriter and conditional object publication, never a Dataset transaction.
use std::path::Path;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow_schema::SchemaRef;
use lance_encoding::version::LanceFileVersion;
use lance_file::v2::writer::{FileWriter, FileWriterOptions};
use lance_io::object_store::{ObjectStore, ObjectStoreRegistry};
use lance_io::object_writer::{ObjectWritePublication, ObjectWriter};
use object_store::{PutMode, PutOptions};
use prost::Message;

use crate::canonical::pangrova::protocol::v2::{
    PhysicalColumnStatistics, PhysicalFileReceipt, PhysicalFileWriteBinding,
    PhysicalFileWriteFragment, ResourceUsage, TaskAttemptId,
};
use crate::physical_payload::OwnedPayload;
use crate::physical_schema::adapt_batch;
use crate::physical_write_metrics::WriteMetrics;
use crate::physical_stage::FileStage;
use crate::storage::{AtomicCommitStore, StorageContext};
use crate::physical_write_plan::{checksum, PhysicalWritePlan};

pub(crate) struct StageConfig<'a> {
    pub directory: &'a Path,
    pub spill_bytes: u64,
    pub object_write_bytes: u64,
}

pub(crate) struct PhysicalWriter {
    storage: StorageContext,
    binding: PhysicalFileWriteBinding,
    attempt: TaskAttemptId,
    schema: SchemaRef,
    stage: FileStage,
    writer: Option<FileWriter>,
    metrics: WriteMetrics,
    closed: bool,
    published: bool,
    failed: bool,
    pub(crate) drained: bool,
    pub(crate) stage_cleaned: bool,
    pub(crate) staging_publication: Option<ObjectWritePublication>,
}

impl PhysicalWriter {
    pub(crate) async fn open(
        storage: StorageContext,
        bytes: &[u8],
        attempt: TaskAttemptId,
        tenant: &str,
        config: StageConfig<'_>,
    ) -> Result<Self, String> {
        let PhysicalWritePlan { binding, attempt, schema, cache_bytes, stage_capacity } = PhysicalWritePlan::decode(
            &storage, bytes, attempt, tenant, config.spill_bytes, config.object_write_bytes,
        )?;
        let stage = FileStage::new(
            config.directory,
            stage_capacity,
        )?;
        let mut store = ObjectStore::local();
        store.inner = Arc::new(stage.bounded_store(store.inner.clone()));
        store.use_constant_size_upload_parts = true;
        let object = ObjectWriter::new(&store, stage.object())
            .await
            .map_err(|error| error.to_string())?;
        let writer = FileWriter::new_lazy(
            object,
            FileWriterOptions {
                data_cache_bytes: Some(cache_bytes),
                keep_original_array: Some(false),
                format_version: Some(LanceFileVersion::V2_0),
                ..Default::default()
            },
        );
        Ok(Self {
            storage,
            metrics: WriteMetrics::new(schema.fields().len()),
            schema,
            binding,
            attempt,
            stage,
            writer: Some(writer),
            closed: false,
            published: false,
            failed: false,
            drained: false,
            stage_cleaned: false,
            staging_publication: None,
        })
    }

    pub(crate) async fn write(&mut self, batch: RecordBatch) -> Result<(), String> {
        if self.closed || self.published || self.failed {
            return Err("Physical writer is closed or failed".into());
        }
        self.failed = true;
        let input_bytes = batch.get_array_memory_size() as u64;
        let adapted = adapt_batch(
            &batch,
            self.schema.clone(),
            &mut self.metrics.columnar_conversion_copied_bytes,
        )
        .map_err(|error| error.to_string())?;
        self.writer
            .as_mut()
            .ok_or("Physical writer is missing")?
            .write_batch(&adapted)
            .await
            .map_err(|error| error.to_string())?;
        self.metrics.record(&adapted, input_bytes)?;
        self.failed = false;
        Ok(())
    }

    /// Closes the actual encoder before the caller obtains an exact-sized Native payload allocation.
    pub(crate) async fn finish_stage(&mut self) -> Result<u64, String> {
        if self.published || self.failed {
            return Err("Physical writer has published or failed".into());
        }
        if !self.closed {
            self.closed = true;
            self.failed = true;
            let writer = self.writer.as_mut().ok_or("Physical writer is missing")?;
            if self.metrics.rows == 0 {
                let outcome = writer.abort().await;
                self.drained = true;
                self.staging_publication = Some(outcome.publication);
                if !outcome.failures.is_empty() {
                    return Err(outcome.failures.join("; "));
                }
                self.failed = false;
                return Ok(0);
            }
            let rows = writer.finish().await.map_err(|error| error.to_string())?;
            if rows != self.metrics.rows {
                return Err("Closed physical file rows differ from actual writer input".into());
            }
            self.stage.size()?;
            if self.stage.version()? != (0, 3) {
                return Err("Physical writer produced an unexpected actual encoding".into());
            }
            self.failed = false;
        }
        if self.metrics.rows == 0 {
            return Ok(0);
        }
        if self.stage.version()? != (0, 3) {
            return Err("Physical writer produced an unexpected actual encoding".into());
        }
        self.stage.size()
    }

    pub(crate) fn empty_fragment(&mut self) -> Result<Vec<u8>, String> {
        if !self.closed || self.metrics.rows != 0 || self.published || self.failed {
            return Err(
                "Only a closed, genuinely empty physical writer has an empty receipt".into(),
            );
        }
        self.published = true;
        Ok(self.fragment(Vec::new()).encode_to_vec())
    }

    pub(crate) async fn publish(&mut self, mut payload: OwnedPayload) -> Result<Vec<u8>, String> {
        if !self.closed || self.metrics.rows == 0 || self.published || self.failed {
            return Err(
                "Physical publication requires one successfully closed nonempty file".into(),
            );
        }
        self.failed = true;
        let size = self.stage.size()?;
        let (major, minor) = self.stage.version()?;
        let digest = self.stage.load(payload.as_mut_slice())?;
        let minimum = self.binding.files[0]
            .restored_max_sequence
            .checked_add(1)
            .ok_or("Sequence overflow")?;
        let maximum = minimum
            .checked_add(i64::try_from(self.metrics.rows - 1).map_err(|_| "Sequence overflow")?)
            .ok_or("Sequence overflow")?;
        let uri = &self.binding.files[0].opaque_location;
        let backend = AtomicCommitStore::for_uri(uri)?;
        let (store, path) = ObjectStore::from_uri_and_params(
            Arc::new(ObjectStoreRegistry::default()),
            uri,
            &self.storage.params(backend.store_params()),
        )
        .await
        .map_err(|error| error.to_string())?;
        // No HEAD claim, copy-if-absent emulation or retry with Overwrite. PutPayload clones retain
        // the actual Native pool owner until the last request body clone has been dropped.
        store
            .inner
            .put_opts(
                &path,
                payload.into_bytes().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| format!("Immutable physical file creation failed: {error}"))?;
        self.published = true;
        let columns = self
            .binding
            .columns
            .iter()
            .zip(&self.metrics.null_counts)
            .map(|(column, count)| PhysicalColumnStatistics {
                field_id: column.field_id,
                column_name: column.name.clone(),
                null_count: Some(*count),
                collection_policy: "SDK_DISABLED".into(),
                ..Default::default()
            })
            .collect();
        let receipt = PhysicalFileReceipt {
            allocation: Some(self.binding.files[0].clone()),
            size_bytes: size,
            physical_rows: self.metrics.rows,
            schema_id: self.binding.schema_id,
            file_format: self.binding.file_format,
            encoding_major: major as u32,
            encoding_minor: minor as u32,
            object_checksum: Some(checksum(&digest)),
            min_sequence: minimum,
            max_sequence: maximum,
            columns,
            ..Default::default()
        };
        Ok(self.fragment(vec![receipt]).encode_to_vec())
    }

    fn fragment(&self, files: Vec<PhysicalFileReceipt>) -> PhysicalFileWriteFragment {
        PhysicalFileWriteFragment {
            contract_version: 1,
            write_id: self.binding.write_id.clone(),
            generation: self.binding.generation.clone(),
            task_attempt: Some(self.attempt.clone()),
            physical_schema_checksum: self.binding.physical_schema_checksum.clone(),
            files,
            input_rows: self.metrics.rows,
            input_bytes: self.metrics.input_bytes,
        }
    }

    pub(crate) fn resource_usage(&self) -> ResourceUsage {
        ResourceUsage {
            columnar_conversion_copied_bytes: self.metrics.columnar_conversion_copied_bytes,
            ..Default::default()
        }
    }

    pub(crate) async fn drain(&mut self) -> Result<(), String> {
        self.closed = true;
        self.failed = true;
        let writer = self.writer.as_mut().ok_or("Physical writer is missing")?;
        let outcome = writer.abort().await;
        // The actual SDK awaits every owned encoder and dispatched upload.
        // Publication errors are not evidence of unfinished CPU / I/O work.
        self.drained = true;
        self.staging_publication = Some(outcome.publication);
        let mut failures = outcome.failures;
        match self.stage.close() {
            Ok(()) => self.stage_cleaned = true,
            Err(error) => {
                failures.push(format!("Private physical staging cleanup failed: {error}"))
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("; "))
        }
    }

    pub(crate) fn can_destroy(&self) -> bool {
        self.drained && self.stage_cleaned
    }
}

impl Drop for PhysicalWriter {
    fn drop(&mut self) {
        drop(self.writer.take());
    }
}
