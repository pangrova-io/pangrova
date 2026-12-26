//! Exact registration binds the original canonical task, seal and write binding.
use super::codec::{failure, receipt, rejected, unavailable};
use super::transport::MAX_REGISTER_ORIGINAL_TASK_BYTES;
use super::SourceAuthorityService;
use crate::codec::{invalid, required, route, time};
use meta_protocol::command_model::TypedResponse;
use meta_protocol::rpc as wire;
use meta_raft::state_machine::read_deadline::ReadDeadline;
use meta_raft::state_machine::ReadFailure;
use sha2::{Digest, Sha256};
use tonic::{Response, Status};

pub(super) fn registration_operation_id(
    request: &wire::RegisterOriginalSourceTaskRequest,
) -> [u8; 32] {
    use prost::Message;
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-META-ORIGINAL-SOURCE-TASK-SELECTION-OP-V17\0");
    digest.update(request.encode_to_vec());
    digest.finalize().into()
}
fn task_frame_reference(
    w: wire::OriginalTaskFrameReference,
) -> Result<meta_protocol::immutable_root_ref::ImmutableObjectRef, Status> {
    use meta_protocol::immutable_root_ref::{ImmutableObjectRef, ObjectProvider};
    let provider = match w.provider {
        1 => ObjectProvider::S3,
        2 => ObjectProvider::Oss,
        _ => return Err(invalid("exact original task frame provider")),
    };
    if w.scope_sha256.len() != 32
        || w.content_sha256.len() != 32
        || w.size_bytes == 0
        || w.size_bytes > meta_protocol::source_input_frame::MAX_INPUT_FRAME_BYTES
    {
        return Err(invalid("original task frame reference bound"));
    }
    let scope: [u8; 32] = w
        .scope_sha256
        .try_into()
        .map_err(|_| invalid("original task frame scope"))?;
    let content: [u8; 32] = w
        .content_sha256
        .try_into()
        .map_err(|_| invalid("original task frame content"))?;
    let size = i64::try_from(w.size_bytes).map_err(|_| invalid("original task frame size"))?;
    let reference = ImmutableObjectRef {
        provider,
        scope_sha256: scope,
        object_key: w.object_key,
        version_id: w.version_id,
        size_bytes: size,
        content_sha256: content,
    };
    reference
        .validate(meta_protocol::source_input_frame::MAX_INPUT_FRAME_BYTES)
        .map_err(|_| invalid("original task frame reference"))?;
    Ok(reference)
}

pub(super) async fn register(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::RegisterOriginalSourceTaskRequest,
) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
    use meta_protocol::{
        original_v2::pangrova::protocol::v2::{
            TaskAdmissionSealRequest, TaskRequest, WriteOutputBinding,
        },
        source_task_model::OriginalTaskSelectionRequest,
    };
    use prost::Message;
    use wire::source_authority_mutation_response::Result as R;

    let mut w = request;
    if w.encoded_len() > MAX_REGISTER_ORIGINAL_TASK_BYTES {
        return Err(Status::resource_exhausted("source task registration bound"));
    }
    let operation_id = registration_operation_id(&w);
    let route = route(required(w.route.take(), "exact original source route")?)?;
    let absolute = time(required(
        w.absolute_deadline.take(),
        "exact original task deadline",
    )?)?;
    if w.execution_id.is_empty()
        || w.execution_id.len() > 128
        || w.task_id.is_empty()
        || w.task_id.len() > 128
        || w.worker_id.is_empty()
        || w.worker_id.len() > 128
    {
        return Err(invalid("original task selection selector"));
    }
    let max_frame = meta_protocol::source_input_frame::MAX_INPUT_FRAME_BYTES;
    if w.task_request.is_empty()
        || w.task_request.len() as u64 > max_frame
        || w.admission_seal.is_empty()
        || w.admission_seal.len() > 64 * 1024
        || w.original_write_binding.is_empty()
        || w.original_write_binding.len() as u64 > max_frame
    {
        return Err(invalid("original task selection frame bound"));
    }
    let task_request = TaskRequest::decode(w.task_request.as_slice())
        .map_err(|_| invalid("malformed original task request"))?;
    let seal = TaskAdmissionSealRequest::decode(w.admission_seal.as_slice())
        .map_err(|_| invalid("malformed original task seal"))?;
    let binding = WriteOutputBinding::decode(w.original_write_binding.as_slice())
        .map_err(|_| invalid("malformed original write binding"))?;
    if task_request.encode_to_vec() != w.task_request
        || seal.encode_to_vec() != w.admission_seal
        || binding.encode_to_vec() != w.original_write_binding
    {
        return Err(invalid("noncanonical original task selection bytes"));
    }
    let attempt = task_request
        .attempt
        .as_ref()
        .ok_or_else(|| invalid("missing original task attempt"))?;
    if attempt.query_or_job_id != w.execution_id || attempt.task_id != w.task_id {
        return Err(invalid(
            "original task selection differs from request attempt",
        ));
    }
    if seal.attempt.as_ref() != Some(attempt)
        || seal.deadline_epoch_ms != task_request.deadline_epoch_ms
    {
        return Err(invalid("original task seal differs from request"));
    }
    let expected_ms = absolute
        .epoch_second
        .checked_mul(1000)
        .and_then(|v| v.checked_add(i64::from(absolute.nano / 1_000_000)));
    if absolute.nano % 1_000_000 != 0
        || expected_ms
            != Some(
                i64::try_from(task_request.deadline_epoch_ms)
                    .map_err(|_| invalid("original task deadline"))?,
            )
    {
        return Err(invalid(
            "original task selection deadline differs from request deadline",
        ));
    }
    let write_binding_frame = task_frame_reference(required(
        w.write_binding_frame.take(),
        "original write binding frame",
    )?)?;
    let request_frame =
        task_frame_reference(required(w.request_frame.take(), "original request frame")?)?;
    let write_sha: [u8; 32] = Sha256::digest(&w.original_write_binding).into();
    let request_sha: [u8; 32] = Sha256::digest(&w.task_request).into();
    if write_binding_frame.content_sha256 != write_sha
        || write_binding_frame.size_bytes != w.original_write_binding.len() as i64
        || request_frame.content_sha256 != request_sha
        || request_frame.size_bytes != w.task_request.len() as i64
    {
        return Err(invalid(
            "original task frame reference differs from exact content",
        ));
    }
    let mut auth = [0u8; 32];
    if w.authorization_receipt_sha256.len() != 32 {
        return Err(invalid("original authorization receipt digest length"));
    }
    auth.copy_from_slice(&w.authorization_receipt_sha256);
    let mut partitions = Vec::with_capacity(w.partitions.len());
    for p in &w.partitions {
        partitions.push((p.stage, p.partition));
    }
    let original = OriginalTaskSelectionRequest {
        operation_id: operation_id.to_vec(),
        execution_id: w.execution_id,
        task_id: w.task_id,
        worker_id: w.worker_id,
        raw_request: w.task_request,
        raw_seal: w.admission_seal,
        raw_write_binding: w.original_write_binding,
        write_binding_frame,
        request_frame,
        authorization_receipt_sha256: auth,
        partitions,
    };
    if original.validate_selector().is_err() {
        return Err(invalid("invalid original task selection selector"));
    }
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        match service
            .root
            .register_original_source_task(
                route,
                original,
                None,
                certificate,
                d,
                service.clock.clone(),
            )
            .await?
        {
            TypedResponse::SourceAuthority(r) => Ok(R::Receipt(receipt(r)?)),
            TypedResponse::SourceAuthorityRejected { reason, .. } => {
                Ok(R::Unavailable(rejected(reason)))
            }
            TypedResponse::NotAdmitted { .. } => Ok(R::Unavailable(unavailable(4))),
            TypedResponse::ArchiveUnavailable { .. } => Ok(R::Unavailable(unavailable(9))),
            _ => Err(ReadFailure::Unavailable),
        }
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::SourceAuthorityMutationResponse {
        result: Some(result),
    }))
}
