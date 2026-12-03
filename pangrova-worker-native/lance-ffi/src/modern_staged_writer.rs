//! Private official Lance 15 physical writer adaptation. The application owns
//! the bounded local spill; the SDK owns only encoding and its Writer SPI.
//! It publishes no provider object and does not claim failure/abort drain
//! evidence. The existing production ABI and writer remain separately gated.
use std::{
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

use crate::physical_stage::{FileStage, LocalStageOutput};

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

/// A private physical stage for the original ordinary V2.0 file grammar.
/// Future provider publication and failure joins are independent gates;
/// successful SDK file closure alone cannot establish either.
pub(crate) struct ModernStagedWriter {
    // Drop the SDK writer and its local sink before the temporary stage.
    writer: Option<FileWriter>,
    stage: FileStage,
    schema: SchemaRef,
    rows: u64,
    state: StageState,
}

impl ModernStagedWriter {
    pub(crate) fn open(
        parent: &Path,
        spill_bytes: u64,
        writer_cache_bytes: u64,
        schema: SchemaRef,
    ) -> Result<Self> {
        if writer_cache_bytes == 0 || writer_cache_bytes > i64::MAX as u64 {
            return Err(Error::invalid_input(
                "Modern physical writer requires an explicit cache bound",
            ));
        }
        // This ordinary physical cohort deliberately preserves the historical
        // wire grammar and V1 schema fence. It is not a Blob writer.
        crate::physical_file::legacy_digest(schema.as_ref())?;
        let stage = FileStage::new(parent, spill_bytes).map_err(Error::invalid_input)?;
        let sink = OfficialStageSink(stage.open_local_output()?);
        let writer = versions::create_writer(
            ConcreteFileVersion::V2_0,
            Box::new(sink),
            Schema::try_from(schema.as_ref())?,
            FileWriterOptions {
                data_cache_bytes: Some(writer_cache_bytes),
                max_page_bytes: Some(writer_cache_bytes),
                keep_original_array: Some(false),
            },
        )?;
        Ok(Self {
            writer: Some(writer),
            stage,
            schema,
            rows: 0,
            state: StageState::Open,
        })
    }

    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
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
        let rows = self
            .rows
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| Error::invalid_input("Modern physical stage row count overflow"))?;
        if batch.num_rows() != 0 {
            self.writer
                .as_mut()
                .ok_or_else(|| Error::invalid_input("Modern physical stage writer is missing"))?
                .write_batch(batch)
                .await?;
        }
        self.rows = rows;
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
        if self.rows == 0 {
            // This writer never entered encoding or wrote a payload. No
            // physical file receipt is created for a logical empty result.
            drop(writer);
            self.state = StageState::Closed(None);
            return Ok(None);
        }
        let summary = writer.finish().await?;
        drop(writer);
        if summary.num_rows != self.rows
            || summary.size_bytes != self.stage.size().map_err(Error::invalid_input)?
            || self.stage.version().map_err(Error::invalid_input)? != (0, 3)
        {
            return Err(Error::invalid_input(
                "Official closed stage differs from the actual write summary",
            ));
        }
        self.state = StageState::Closed(Some(summary));
        Ok(Some(summary))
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use futures::TryStreamExt;
    use object_store::{local::LocalFileSystem, ObjectStore};
    use std::sync::Arc;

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
            let observed = crate::control_metadata::observe(store.as_ref(), stage.object(), None)
                .await
                .unwrap();
            let exact = crate::exact_object::ExactObject::new(store, observed, 1_048_576).unwrap();
            let reader = crate::physical_file::open_exact_file(
                exact,
                ConcreteFileVersion::V2_0,
                3,
                Some(crate::physical_file::legacy_digest(schema.as_ref()).unwrap()),
                crate::physical_file::METADATA_BUDGET,
            )
            .await
            .unwrap();
            let mut batches =
                crate::physical_file::read_projected(&reader, &["key", "label"], 0..3, 2)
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
