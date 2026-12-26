//! Canonical task-selection frames from the original v2 descriptor.
use crate::{
    original_v2::pangrova::protocol::v2::{
        OriginalArrowInputAllocation, TaskAdmissionSealRequest, TaskRequest, WriteOutputBinding,
    },
    source_input_frame::MAX_INPUT_FRAME_BYTES,
    storage_model::CodecError,
};
use prost::Message;

#[cfg(test)]
mod tests;

/// Malformed protobuf returns an error. Out-of-bounds or noncanonical inputs
/// are ineligible for selection and return no frames.
pub fn decode_canonical_original_task_frames(
    raw_request: &[u8],
    raw_seal: &[u8],
    raw_write: &[u8],
) -> Result<Option<(TaskRequest, TaskAdmissionSealRequest, WriteOutputBinding)>, CodecError> {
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
    Ok(Some((request, seal, write)))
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
