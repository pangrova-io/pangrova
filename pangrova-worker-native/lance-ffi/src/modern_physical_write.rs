//! Ordinary allocated physical write using the official SDK 15 encoder and
//! official Object Store conditional create. This is not a Dataset commit.
//! The production C ABI remains gated until its cancellation and ownership
//! lifecycle can join every SDK task, including failed writes.
use std::path::Path;

use arrow_array::RecordBatch;
use object_store::{PutMode, PutOptions};
use prost::Message;

use crate::canonical::pangrova::protocol::v2::{ResourceUsage, TaskAttemptId};
use crate::modern_staged_writer::ModernStagedWriter;
use crate::physical_payload::OwnedPayload;
use crate::physical_write_plan::{file_receipt, fragment, PhysicalWritePlan};
use crate::storage::StorageContext;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Open,
    Sealed(u64),
    Published,
    Failed,
}

/// The exact canonical allocation owns the encoder throughout staging and
/// publication. Callers never supply a different output URI after encoding.
pub(crate) struct AllocatedPhysicalWriter {
    storage: StorageContext,
    plan: PhysicalWritePlan,
    stage: ModernStagedWriter,
    phase: Phase,
}

impl AllocatedPhysicalWriter {
    pub(crate) fn open(
        storage: StorageContext, binding: &[u8], attempt: TaskAttemptId, tenant: &str,
        spill_directory: &Path, spill_bytes: u64, object_write_bytes: u64,
    ) -> Result<Self, String> {
        let plan = PhysicalWritePlan::decode(
            &storage, binding, attempt, tenant, spill_bytes, object_write_bytes,
        )?;
        let stage = ModernStagedWriter::open_for_plan(spill_directory, &plan)
            .map_err(|error| error.to_string())?;
        Ok(Self { storage, plan, stage, phase: Phase::Open })
    }

    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<(), String> {
        if self.phase != Phase::Open {
            return Err("Physical writer is closed or failed".into());
        }
        self.phase = Phase::Failed;
        self.stage.write_native_rows(batch).await.map_err(|error| error.to_string())?;
        self.phase = Phase::Open;
        Ok(())
    }

    pub(crate) async fn finish_stage(&mut self) -> Result<u64, String> {
        match self.phase {
            Phase::Sealed(size) => return Ok(size),
            Phase::Open => {}
            _ => return Err("Physical writer has published or failed".into()),
        }
        self.phase = Phase::Failed;
        let size = self.stage.finish().await.map_err(|error| error.to_string())?
            .map_or(0, |facts| facts.size_bytes);
        self.phase = Phase::Sealed(size);
        Ok(size)
    }

    pub(crate) fn empty_fragment(&mut self) -> Result<Vec<u8>, String> {
        if self.phase != Phase::Sealed(0) || self.stage.metrics().rows != 0 {
            return Err("Only a closed, genuinely empty physical writer has an empty receipt".into());
        }
        let result = fragment(&self.plan.binding, &self.plan.attempt, self.stage.metrics(), Vec::new());
        self.phase = Phase::Published;
        Ok(result.encode_to_vec())
    }

    pub(crate) async fn publish(&mut self, mut payload: OwnedPayload) -> Result<Vec<u8>, String> {
        let Phase::Sealed(size) = self.phase else {
            return Err("Physical publication requires one successfully closed nonempty file".into());
        };
        if size == 0 { return Err("Physical publication requires nonempty encoded bytes".into()); }
        self.phase = Phase::Failed;
        let facts = self.stage.closed_facts().map_err(|error| error.to_string())?;
        let stage = self.stage.closed_stage().map_err(|error| error.to_string())?;
        let digest = stage.load(payload.as_mut_slice())?;
        if digest != facts.content_sha256 {
            return Err("Physical payload differs from the closed SDK encoding".into());
        }
        let (major, minor) = stage.version()?;
        let receipt = file_receipt(&self.plan.binding, &facts.metrics, size, major, minor, &digest)?;
        let uri = &self.plan.binding.files[0].opaque_location;
        let (store, path) = self.storage.ordinary_object_store(uri).await?;
        // One conditional create, exactly the allocated object. No check-and-
        // overwrite fallback, publication inference or second storage owner.
        store.put_opts(&path, payload.into_bytes().into(), PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        }).await.map_err(|error| format!("Immutable physical file creation failed: {error}"))?;
        self.phase = Phase::Published;
        Ok(fragment(&self.plan.binding, &self.plan.attempt, &facts.metrics, vec![receipt]).encode_to_vec())
    }

    pub(crate) fn resource_usage(&self) -> ResourceUsage {
        ResourceUsage {
            columnar_conversion_copied_bytes: self.stage.metrics().columnar_conversion_copied_bytes,
            ..Default::default()
        }
    }

    /// Success cleanup is explicit. The caller must not infer a successful
    /// failure/cancellation drain from this method.
    pub(crate) fn close_completed_stage(&self) -> Result<(), String> {
        if !matches!(self.phase, Phase::Published | Phase::Sealed(_)) {
            return Err("Physical encoding or publication has not been settled".into());
        }
        self.stage.close_completed_stage().map_err(|error| error.to_string())
    }
}
