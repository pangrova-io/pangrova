//! Submit an original source operation or resolve its exact receipt.
use super::codec::{decode, failure, receipt, rejected};
use super::SourceAuthorityService;
use crate::codec::{required, time, wire_time};
use crate::error::source_authority_reason;
use meta_protocol::command::TypedResponse;
use meta_protocol::rpc as wire;
use meta_raft::replica::ReadDeadline;
use meta_raft::replica::{ReadFailure, SourceAuthorityStatus};
use tonic::{Response, Status};

pub(super) async fn mutate(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::SourceAuthorityMutationRequest,
) -> Result<Response<wire::SourceAuthorityMutationResponse>, Status> {
    use wire::source_authority_mutation_response::Result as R;
    let original = decode(request)?;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), original.absolute_deadline)?;
        if let Err(reason) = original.intent.require_ordinary_authority() {
            return Ok(R::Unavailable(rejected(reason)));
        }
        let (outcome, publication, clock) = service
            .root
            .mutate_source_authority(original, certificate, d, service.clock.clone())
            .await?;
        let reply = match outcome {
            TypedResponse::SourceAuthority(r) => Ok(R::Receipt(receipt(r)?)),
            TypedResponse::LanceBlobReadControlEntered{receipt:r}=>Ok(R::Entered(wire::SourceAuthorityEntered{kind:wire::source_authority_entered::Kind::LanceBlobReadControl as i32,receipt:Some(receipt(r)?)})),
            TypedResponse::SourceStageEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: 1,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::SourceTaskEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: 2,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::CatalogConfigEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: 3,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::QualityResultEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::QualityResult as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::GeneratedPublicationEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::GeneratedPublication as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::NativeProviderEntered {receipt:r}=>Ok(R::Entered(wire::SourceAuthorityEntered{kind:wire::source_authority_entered::Kind::NativeProvider as i32,receipt:Some(receipt(r)?)})),
            TypedResponse::OrdinaryIcebergAppendEntered {receipt: r} => Ok(R::Entered(wire::SourceAuthorityEntered {kind: wire::source_authority_entered::Kind::OrdinaryIcebergAppend as i32, receipt: Some(receipt(r)?)})),
            TypedResponse::IcebergCreateSeedEntered { receipt: r } => Ok(R::Entered(wire::SourceAuthorityEntered {
                kind: wire::source_authority_entered::Kind::IcebergCreateSeed as i32, receipt: Some(receipt(r)?),
            })),
            TypedResponse::MaterializationModeChangeEntered{receipt:r}=>Ok(R::Entered(wire::SourceAuthorityEntered{
                kind:wire::source_authority_entered::Kind::MaterializationModeChange as i32,receipt:Some(receipt(r)?),
            })),
            TypedResponse::MaterializationEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::Materialization as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::EventPublicationEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::EventPublication as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::EventSlotEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::EventSlot as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::PaimonPublicationEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::PaimonPublication as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::TrainingDatasetEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::TrainingDataset as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::LanceOrdinarySlotEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::LanceOrdinarySlot as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::StreamEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::Stream as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
            TypedResponse::SemanticEntered { receipt: r } => {
                Ok(R::Entered(wire::SourceAuthorityEntered {
                    kind: wire::source_authority_entered::Kind::Semantic as i32,
                    receipt: Some(receipt(r)?),
                }))
            }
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
        // A late response may follow a committed append. Never report
        // a definite denial that would let the caller issue a second write.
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

pub(super) async fn resolve(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ResolveSourceAuthorityRequest,
) -> Result<Response<wire::ResolveSourceAuthorityResponse>, Status> {
    use wire::resolve_source_authority_response::Result as R;

    use meta_protocol::source::task::OriginalTaskEvidence;
    use prost::Message;
    if request.original.is_some() && request.encoded_len() > super::transport::SOURCE_REQUEST_BYTES {
        return Err(Status::resource_exhausted("source authority status input bound"));
    }
    let absolute = time(required(request.status_deadline, "independent source status deadline")?)?;
    let cdc_id = match (request.cdc_request_status, request.cdc_request_id.as_slice()) {
        (false, []) => None,
        (true, id) if id.len() == 16 && id != [0; 16]
            && request.original.as_ref().is_some_and(|r| matches!(&r.action,
                Some(wire::source_authority_mutation_request::Action::Cdc(_)))) =>
            Some(<[u8; 16]>::try_from(id).map_err(|_| Status::invalid_argument("invalid CDC request UUID"))?),
        _ => return Err(Status::invalid_argument("CDC status requires a CDC probe and request UUID")),
    };
    let (ordinary, task) = match (request.original, request.registration, request.finish) {
        (Some(value), None, None) => (Some(decode(value)?), None),
        (None, Some(value), None) => {
            let (route, end, original) = super::task::decode_registration(value)?;
            let id = original.operation_id.clone();
            (None, Some((route, end, id, OriginalTaskEvidence::Issued(original))))
        }
        (None, None, Some(value)) => {
            let (route, end, original) = super::task::decode_finish(value)?;
            let id = original.operation_id.clone();
            (None, Some((route, end, id, OriginalTaskEvidence::Finished(original))))
        }
        _ => return Err(Status::invalid_argument("expected one exact original source operation")),
    };
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let (outcome, publication, clock, operation_id, intent_sha256) = if let Some(original) = ordinary {
            if let Err(reason) = original.intent.require_ordinary_authority() {
                return Ok(R::Unavailable(rejected(reason)));
            }
            let id = original.operation_id.clone();
            let digest = original.intent_sha256;
            let (status, publication, clock) = service.root.resolve_source_request(
                original, certificate, d, service.clock.clone(), cdc_id,
            ).await?;
            (status, publication, clock, id, digest.to_vec())
        } else {
            let (route, end, id, evidence) = task.ok_or(ReadFailure::PermissionDenied)?;
            let ((status, digest), publication, clock) = service.root.resolve_original_source_task(
                route, evidence, end, certificate, d, service.clock.clone(),
            ).await?;
            (status, publication, clock, id, digest.to_vec())
        };
        let reply = match outcome {
            SourceAuthorityStatus::Receipt(r) => Ok(R::Receipt(receipt(r)?)),
            SourceAuthorityStatus::KnownMissing { applied, observed } => {
                Ok(R::Missing(wire::SourceAuthorityMissing {
                    operation_id,
                    intent_sha256,
                    applied: Some(crate::codec::wire_log(applied)),
                    observed_at: Some(wire_time(observed)),
                }))
            }
            SourceAuthorityStatus::CdcConflict => Ok(R::Unavailable(source_authority_reason(
                wire::source_authority_unavailable::Reason::Conflict,
            ))),
            SourceAuthorityStatus::Unavailable => Ok(R::Unavailable(source_authority_reason(
                wire::source_authority_unavailable::Reason::ArchiveUnavailable,
            ))),
        }?;
        publication.check(clock.as_ref())?;
        Ok(reply)
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ResolveSourceAuthorityResponse {
        result: Some(result),
    }))
}
