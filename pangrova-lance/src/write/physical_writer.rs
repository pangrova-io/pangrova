//! Ordinary allocated physical write using the official SDK 15 encoder and
//! official Object Store conditional create. This is not a Dataset commit.
//! The production C ABI remains gated until its cancellation and ownership
//! lifecycle can join every SDK task, including failed writes.
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use arrow_array::RecordBatch;
use object_store::{PutMode, PutOptions};
use prost::Message;

use crate::canonical::pangrova::protocol::v2::{ResourceUsage, TaskAttemptId};
use crate::write::staged_writer::ModernStagedWriter;
use crate::storage::payload::OwnedPayload;
use crate::write::physical_write_plan::{file_receipt, fragment, PhysicalWritePlan, StageConfig};
use crate::write::write_drain::LanceCWriteDrainEvidence;
use crate::storage::execution_context::StorageContext;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Open,
    Sealed(u64),
    Published,
    Drained,
    Failed,
}

/// The exact canonical allocation owns the encoder throughout staging and
/// publication. Callers never supply a different output URI after encoding.
pub(crate) struct AllocatedPhysicalWriter {
    storage: StorageContext,
    plan: PhysicalWritePlan,
    stage: ModernStagedWriter,
    phase: Phase,
    drain: LanceCWriteDrainEvidence,
    payload_release: Option<Arc<AtomicBool>>,
    /// The original staging failure that must stay visible after the drained cleanup.
    failure: Option<String>,
}

impl AllocatedPhysicalWriter {
    pub(crate) async fn open(
        storage: StorageContext, binding: &[u8], attempt: TaskAttemptId, tenant: &str,
        config: StageConfig<'_>,
    ) -> Result<Self, String> {
        let plan = PhysicalWritePlan::decode(
            &storage, binding, attempt, tenant, config.spill_bytes, config.object_write_bytes,
        )?;
        let stage = ModernStagedWriter::open_for_plan(config.directory, &plan)
            .map_err(|error| error.to_string())?;
        Ok(Self { storage, plan, stage, phase: Phase::Open, drain: LanceCWriteDrainEvidence::default(), payload_release: None, failure: None })
    }

    pub(crate) async fn write(&mut self, batch: RecordBatch) -> Result<(), String> {
        if self.phase != Phase::Open {
            return Err("Physical writer is closed or failed".into());
        }
        self.phase = Phase::Failed;
        if let Err(error) = self.stage.write_native_rows(&batch).await {
            let message = error.to_string();
            self.failure = Some(message.clone());
            return Err(message);
        }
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
        let finished = match self.stage.finish().await {
            Ok(facts) => facts,
            Err(error) => {
                let message = error.to_string();
                self.failure = Some(message.clone());
                return Err(message);
            }
        };
        let size = finished.map_or(0, |facts| facts.size_bytes);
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
        let staged = (|| -> Result<_, String> {
            let facts = self.stage.closed_facts().map_err(|error| error.to_string())?;
            let stage = self.stage.closed_stage().map_err(|error| error.to_string())?;
            let digest = stage.load(payload.as_mut_slice())?;
            if digest != facts.content_sha256 {
                return Err("Physical payload differs from the closed SDK encoding".into());
            }
            let (major, minor) = stage.version()?;
            let receipt = file_receipt(&self.plan.binding, &facts.metrics, size, major, minor, &digest)?;
            Ok(receipt)
        })();
        let receipt = match staged {
            Ok(receipt) => receipt,
            Err(message) => {
                self.failure = Some(message.clone());
                return Err(message);
            }
        };
        let uri = &self.plan.binding.files[0].opaque_location;
        let (store, path) = self.storage.ordinary_object_store(uri).await?;
        // One conditional create, exactly the allocated object. No check-and-
        // overwrite fallback, publication inference or second storage owner. A
        // collision leaves nothing staged or published, so the drain stays silent.
        let (bytes, released) = payload.into_tracked_bytes();
        self.payload_release = Some(released);
        store.put_opts(&path, bytes.into(), PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        }).await.map_err(|error| format!("Immutable physical file creation failed: {error}"))?;
        self.phase = Phase::Published;
        Ok(fragment(&self.plan.binding, &self.plan.attempt, self.stage.metrics(), vec![receipt]).encode_to_vec())
    }

    pub(crate) fn resource_usage(&self) -> ResourceUsage {
        ResourceUsage {
            columnar_conversion_copied_bytes: self.stage.metrics().columnar_conversion_copied_bytes,
            ..Default::default()
        }
    }

    /// The released SDK does not prove joins after an earlier SDK failure.
    /// Before any such failure, finish drains all scheduled encoding into
    /// the already bounded local stage; on cancellation this never publishes
    /// a provider object. Cleanup is separately observed.
    pub(crate) async fn drain(&mut self) -> Result<(), String> {
        let nonempty = match self.phase {
            Phase::Open => self.finish_stage().await? != 0,
            Phase::Sealed(size) => size != 0,
            Phase::Published => self.stage.metrics().rows != 0,
            Phase::Drained => return Ok(()),
            Phase::Failed => {
                // Every SDK operation of this writer completes on the calling thread: the
                // encoder writes into the local spill and publication is one awaited
                // conditional create, so a failure leaves no detached task to join. The two
                // owners that can remain are the Native payload and the open local handle.
                if self
                    .payload_release
                    .as_ref()
                    .is_some_and(|status| !status.load(Ordering::Acquire))
                {
                    return Err("Official provider still retains the Native payload owner".into());
                }
                self.stage.abort_failed_stage().map_err(|error| error.to_string())?;
                self.drain.encoders_and_uploads_joined = 1;
                self.drain.staging_publication = 0;
                self.drain.private_stage_cleaned = 1;
                self.phase = Phase::Drained;
                // A poisoned staging failure stays visible exactly once; the drained
                // writer then accepts further close calls without repeating it.
                if let Some(failure) = self.failure.take() {
                    return Err(failure);
                }
                return Ok(());
            }
        };
        if self.payload_release.as_ref().is_some_and(|status| !status.load(Ordering::Acquire)) {
            return Err("Official provider still retains the Native payload owner".into());
        }
        self.drain.encoders_and_uploads_joined = 1;
        self.drain.staging_publication = if nonempty { 2 } else { 1 };
        self.stage.close_completed_stage().map_err(|error| error.to_string())?;
        self.drain.private_stage_cleaned = 1;
        self.phase = Phase::Drained;
        Ok(())
    }

    pub(crate) fn drain_evidence(&self) -> LanceCWriteDrainEvidence { self.drain }

    pub(crate) fn can_destroy(&self) -> bool {
        self.phase == Phase::Drained
            && self.drain.encoders_and_uploads_joined == 1 && self.drain.private_stage_cleaned == 1
    }
}
