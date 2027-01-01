//! Exact registration binds the original canonical task, seal and write binding.
use super::SourceAuthorityService;
use super::codec::{failure, receipt, rejected};
use super::transport::MAX_REGISTER_ORIGINAL_TASK_BYTES;
use crate::codec::{invalid, require_sha256_bytes, required, route, time};
use crate::error::source_authority_reason;
use meta_protocol::command::{InstantValue, MetaScopeRoute, TypedResponse};
use meta_protocol::rpc as wire;
use meta_protocol::source::task::{
    OriginalTaskSelectionRequest, frames::decode_canonical_original_task_frames,
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use sha2::{Digest, Sha256};
use tonic::{Response, Status};

#[cfg(test)]
mod tests;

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
) -> Result<meta_protocol::object::ImmutableObjectRef, Status> {
    use meta_protocol::object::{ImmutableObjectRef, ObjectProvider};
    let provider = match w.provider {
        1 => ObjectProvider::S3,
        2 => ObjectProvider::Oss,
        _ => return Err(invalid("exact original task frame provider")),
    };
    Ok(ImmutableObjectRef {
        provider,
        scope_sha256: require_sha256_bytes(w.scope_sha256)?,
        object_key: w.object_key,
        version_id: w.version_id,
        size_bytes: i64::try_from(w.size_bytes).map_err(|_| invalid("original task frame size"))?,
        content_sha256: require_sha256_bytes(w.content_sha256)?,
    })
}

pub(super) fn decode_registration(
    w: wire::RegisterOriginalSourceTaskRequest,
) -> Result<(MetaScopeRoute, InstantValue, OriginalTaskSelectionRequest), Status> {
    use prost::Message;

    if w.encoded_len() > MAX_REGISTER_ORIGINAL_TASK_BYTES {
        return Err(Status::resource_exhausted("source task registration bound"));
    }
    let operation_id = registration_operation_id(&w);
    let route = route(required(w.route, "exact original source route")?)?;
    let absolute = time(required(
        w.absolute_deadline,
        "exact original task deadline",
    )?)?;
    let original = OriginalTaskSelectionRequest {
        operation_id: operation_id.to_vec(),
        execution_id: w.execution_id,
        task_id: w.task_id,
        worker_id: w.worker_id,
        raw_request: w.task_request,
        raw_seal: w.admission_seal,
        raw_write_binding: w.original_write_binding,
        write_binding_frame: task_frame_reference(required(
            w.write_binding_frame,
            "original write binding frame",
        )?)?,
        request_frame: task_frame_reference(required(w.request_frame, "original request frame")?)?,
        authorization_receipt_sha256: require_sha256_bytes(w.authorization_receipt_sha256)?,
        partitions: w
            .partitions
            .into_iter()
            .map(|p| (p.stage, p.partition))
            .collect(),
    };
    // The protocol validates the selector, including both immutable references.
    original
        .validate_selector()
        .map_err(|_| invalid("invalid original task selection selector"))?;
    let frames = decode_canonical_original_task_frames(
        &original.raw_request,
        &original.raw_seal,
        &original.raw_write_binding,
    )
    .map_err(|_| invalid("malformed original task selection bytes"))?
    .ok_or_else(|| invalid("noncanonical or out-of-bounds original task selection bytes"))?;
    let (task_request, seal, _) = frames.messages();
    let attempt = task_request
        .attempt
        .as_ref()
        .ok_or_else(|| invalid("missing original task attempt"))?;
    if attempt.query_or_job_id != original.execution_id || attempt.task_id != original.task_id {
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
    for (reference, raw) in [
        (&original.request_frame, &original.raw_request),
        (&original.write_binding_frame, &original.raw_write_binding),
    ] {
        let digest: [u8; 32] = Sha256::digest(raw).into();
        if reference.content_sha256 != digest || reference.size_bytes != raw.len() as i64 {
            return Err(invalid(
                "original task frame reference differs from exact content",
            ));
        }
    }
    Ok((route, absolute, original))
}

pub(super) async fn register(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::RegisterOriginalSourceTaskRequest,
) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
    let (route, absolute, original) = decode_registration(request)?;
    submit(
        service,
        certificate,
        route,
        absolute,
        meta_protocol::source::task::OriginalTaskEvidence::Issued(original),
    )
    .await
}

pub(super) async fn finish(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    w: wire::FinishOriginalSourceTaskRequest,
) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
    let (route, absolute, input) = decode_finish(w)?;
    submit(
        service,
        certificate,
        route,
        absolute,
        meta_protocol::source::task::OriginalTaskEvidence::Finished(input),
    )
    .await
}

pub(super) fn decode_finish(
    w: wire::FinishOriginalSourceTaskRequest,
) -> Result<(MetaScopeRoute, InstantValue, meta_protocol::source::task::OriginalTaskFinishRequest), Status> {
    use meta_protocol::source::task::OriginalTaskFinishRequest;
    use prost::Message;
    if w.encoded_len() > MAX_REGISTER_ORIGINAL_TASK_BYTES {
        return Err(Status::resource_exhausted("original terminal input bound"));
    }
    let mut digest = Sha256::new();
    digest.update(b"PANGROVA-META-ORIGINAL-SOURCE-TASK-FINISH-OP-V17\0");
    digest.update(w.encode_to_vec());
    let operation_id = digest.finalize().to_vec();
    let route = route(required(w.route, "original terminal route")?)?;
    let absolute = time(required(w.absolute_deadline, "original terminal deadline")?)?;
    let input = OriginalTaskFinishRequest {
        operation_id,
        execution_id: w.execution_id,
        task_id: w.task_id,
        absolute_deadline: absolute,
        report_sequence: w.report_sequence,
        raw_request: w.task_request,
        raw_report: w.task_report,
        raw_winner: w.original_winner,
        winner_frame: task_frame_reference(required(w.winner_frame, "original winner frame")?)?,
    };
    input
        .validate_selector()
        .map_err(|_| invalid("invalid original terminal selector"))?;
    Ok((route, absolute, input))
}

pub(super) async fn stage_result(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    w: wire::RecordOriginalStageResultRequest,
) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
    use prost::Message;
    if w.encoded_len() > 300 * 1024 + 4096 {
        return Err(Status::resource_exhausted("original native response bound"));
    }
    let mut hash = Sha256::new();
    hash.update(b"PANGROVA-META-ORIGINAL-NATIVE-STAGE-RESULT-V17\0");
    hash.update(w.encode_to_vec());
    let route = route(required(w.route, "stage result route")?)?;
    let absolute = time(required(w.absolute_deadline, "stage result deadline")?)?;
    let input = meta_protocol::source::stage::result::OriginalStageResult {
        operation_id: hash.finalize().to_vec(),
        execution_id: w.execution_id,
        absolute_deadline: absolute,
        fingerprint: w
            .commit_fingerprint
            .try_into()
            .map_err(|_| invalid("stage result fingerprint"))?,
        invocation: w.invocation_id,
        action: w.action,
        ordinal: w
            .ordinal
            .map(u16::try_from)
            .transpose()
            .map_err(|_| invalid("stage ordinal"))?,
        response: w.native_response,
    };
    input
        .validate()
        .map_err(|_| invalid("stage result selector or response bounds"))?;
    submit(
        service,
        certificate,
        route,
        absolute,
        meta_protocol::source::task::OriginalTaskEvidence::StageResult(input),
    )
    .await
}
pub(super) async fn blob_read_control(service:&SourceAuthorityService,certificate:[u8;32],w:wire::AdvanceOriginalBlobReadControlRequest)
    ->Result<Response<wire::SourceAuthorityMutationResponse>,Status>{
    use meta_protocol::source::lance::read_control::{Advance,Phase};
    let route=route(required(w.route,"original read route")?)?;let deadline=time(required(w.absolute_deadline,"original read deadline")?)?;
    let phase=match w.phase{1 if w.joined_result_sha256.is_empty()=>Phase::Enter,2=>Phase::Joined(require_sha256_bytes(w.joined_result_sha256)?),
       _=>return Err(invalid("original Native read phase"))};
    let a=Advance{execution:w.execution_id,ticket:require_sha256_bytes(w.control_sha256)?,command:require_sha256_bytes(w.command_sha256)?,scope:require_sha256_bytes(w.original_read_scope_sha256)?,
        opcode:u8::try_from(w.operation).map_err(|_|invalid("original Native read opcode"))?,phase,deadline};
    a.validate().map_err(|_|invalid("original Native read selection"))?;
    submit(service,certificate,route,deadline,meta_protocol::source::task::OriginalTaskEvidence::BlobReadControl(a)).await
}
async fn submit(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    route: MetaScopeRoute,
    absolute: InstantValue,
    evidence: meta_protocol::source::task::OriginalTaskEvidence,
) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
    use meta_protocol::source::task::OriginalTaskEvidence;
    use wire::source_authority_mutation_response::Result as R;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let (outcome, publication, clock) = match evidence {
            OriginalTaskEvidence::Issued(input) => {
                service
                    .root
                    .register_original_source_task(
                        route,
                        input,
                        None,
                        certificate,
                        d,
                        service.clock.clone(),
                    )
                    .await
            }
            OriginalTaskEvidence::BlobReadControl(input) =>service.root.advance_original_blob_read_control(route,input,None,certificate,d,service.clock.clone()).await,
            OriginalTaskEvidence::StageResult(input) => {
                service
                    .root
                    .record_original_stage_result(
                        route,
                        input,
                        None,
                        certificate,
                        d,
                        service.clock.clone(),
                    )
                    .await
            }
            OriginalTaskEvidence::Finished(input) => {
                service
                    .root
                    .finish_original_source_task(
                        route,
                        input,
                        None,
                        certificate,
                        d,
                        service.clock.clone(),
                    )
                    .await
            }
        }?;
        let reply = match outcome {
            TypedResponse::LanceBlobReadControlEntered{receipt:r}=>Ok(R::Entered(wire::SourceAuthorityEntered{kind:wire::source_authority_entered::Kind::LanceBlobReadControl as i32,receipt:Some(receipt(r)?)})),
            TypedResponse::SourceAuthority(r) => Ok(R::Receipt(receipt(r)?)),
            TypedResponse::SourceAuthorityRejected { reason, .. } => {
                Ok(R::Unavailable(rejected(reason)))
            }
            TypedResponse::NotAdmitted { .. } => Ok(R::Unavailable(source_authority_reason(
                wire::source_authority_unavailable::Reason::Capacity,
            ))),
            TypedResponse::ArchiveUnavailable { .. } => {
                Ok(R::Unavailable(source_authority_reason(
                    wire::source_authority_unavailable::Reason::ArchiveUnavailable,
                )))
            }
            _ => Err(ReadFailure::Unavailable),
        }?;
        // The append may have committed before authorization expired.
        publication
            .check(clock.as_ref())
            .map_err(|_| ReadFailure::Unavailable)?;
        Ok(reply)
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::SourceAuthorityMutationResponse {
        result: Some(result),
    }))
}
