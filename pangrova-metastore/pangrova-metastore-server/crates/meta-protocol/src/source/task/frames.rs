//! Canonical task-selection frames from the original v2 descriptor.
use super::sha;
use crate::{
    index::Hash, object::ImmutableObjectRef, source::input::MAX_INPUT_FRAME_BYTES,
    storage::CodecError,
};
/// Generated original v2 frame message types exposed through this domain
/// module so callers need not reach into the capability crate's raw bindings.
pub use meta_capability::original_v2::pangrova::protocol::v2::{
    write_output_binding, OriginalArrowInputAllocation, TaskAdmissionSealRequest, TaskAttemptId,
    TaskRequest, WriteOutputBinding,
};
use prost::Message;

#[cfg(test)]
mod tests;

/// Original immutable inputs and their canonical decoded messages. A successful
/// decode establishes only the byte representation. Issuance still checks both
/// immutable references and every current authorization condition.
pub struct CanonicalTaskFrames<'a> {
    raw_request: &'a [u8],
    raw_seal: &'a [u8],
    raw_write: &'a [u8],
    request: TaskRequest,
    seal: TaskAdmissionSealRequest,
    write: WriteOutputBinding,
}

impl CanonicalTaskFrames<'_> {
    pub fn messages(&self) -> (&TaskRequest, &TaskAdmissionSealRequest, &WriteOutputBinding) {
        (&self.request, &self.seal, &self.write)
    }

    pub(super) fn require_exact_inputs(
        &self,
        request: &ImmutableObjectRef,
        write: &ImmutableObjectRef,
    ) -> Result<(), CodecError> {
        request.validate(MAX_INPUT_FRAME_BYTES)?;
        if request.content_sha256 != sha(self.raw_request)
            || request.size_bytes != self.raw_request.len() as i64
            || write.content_sha256 != sha(self.raw_write)
            || write.size_bytes != self.raw_write.len() as i64
        {
            return Err(CodecError::Inconsistent);
        }
        Ok(())
    }

    pub(super) fn seal_sha256(&self) -> Hash {
        sha(self.raw_seal)
    }
}

/// Malformed protobuf returns an error. Out-of-bounds or noncanonical inputs
/// are ineligible for selection and return no frames.
pub fn decode_canonical_original_task_frames<'a>(
    raw_request: &'a [u8],
    raw_seal: &'a [u8],
    raw_write: &'a [u8],
) -> Result<Option<CanonicalTaskFrames<'a>>, CodecError> {
    if raw_request.is_empty()
        || raw_request.len() as u64 > MAX_INPUT_FRAME_BYTES
        || raw_seal.is_empty()
        || raw_seal.len() > 64 * 1024
        || raw_write.is_empty()
        || raw_write.len() as u64 > MAX_INPUT_FRAME_BYTES
    {
        return Ok(None);
    }
    let request = TaskRequest::decode(raw_request).map_err(|_| CodecError::NonCanonical)?;
    let seal = TaskAdmissionSealRequest::decode(raw_seal).map_err(|_| CodecError::NonCanonical)?;
    let write = WriteOutputBinding::decode(raw_write).map_err(|_| CodecError::NonCanonical)?;
    if encode_original_task_request(&request) != raw_request
        || encode_task_admission_seal(&seal) != raw_seal
        || encode_write_output_binding(&write) != raw_write
    {
        return Ok(None);
    }
    Ok(Some(CanonicalTaskFrames {
        raw_request,
        raw_seal,
        raw_write,
        request,
        seal,
        write,
    }))
}

pub fn encode_original_task_request(value: &TaskRequest) -> Vec<u8> {
    value.encode_to_vec()
}

pub fn encode_task_admission_seal(value: &TaskAdmissionSealRequest) -> Vec<u8> {
    value.encode_to_vec()
}

pub fn encode_write_output_binding(value: &WriteOutputBinding) -> Vec<u8> {
    value.encode_to_vec()
}

pub fn encode_original_arrow_input_allocation(value: &OriginalArrowInputAllocation) -> Vec<u8> {
    value.encode_to_vec()
}

/// Identity commitment used by the Coordinator's single-participant task roster.
pub fn worker_execution_sha256(
    worker: &meta_capability::original_v2::pangrova::protocol::v2::WorkerExecutionIdentity,
) -> Hash {
    sha(&worker.encode_to_vec())
}
