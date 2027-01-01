// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::source::ai_model::{AiModelDirectory, Kind};
use meta_protocol::{
    rpc as wire,
    source::ai_model::{Model, Query},
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

fn kind_from_wire(value: i32) -> Result<Kind, Status> {
    match wire::ModelKind::try_from(value).map_err(|_| invalid("unknown model kind"))? {
        wire::ModelKind::AiComplete => Ok(Kind::AiComplete),
        wire::ModelKind::Multimodal => Ok(Kind::Multimodal),
        _ => Err(invalid("AI model kind must be AI_COMPLETE or MULTIMODAL")),
    }
}

fn kind_to_wire(kind: Kind) -> wire::ModelKind {
    match kind {
        Kind::AiComplete => wire::ModelKind::AiComplete,
        Kind::Multimodal => wire::ModelKind::Multimodal,
    }
}

fn row(model: Model) -> wire::AiModelRevision {
    wire::AiModelRevision {
        tenant: model.tenant,
        name: model.name,
        kind: kind_to_wire(model.kind) as i32,
        incarnation: model.incarnation.to_vec(),
        version: model.version,
        provider: model.provider,
        model: model.model,
        endpoint: model.endpoint,
        credential_reference: model.credential_reference,
        capabilities: model.capabilities,
        max_output_tokens: model.max_output_tokens,
        max_media_bytes: model.max_media_bytes,
        max_batch: model.max_batch,
        max_rps: model.max_rps,
        deployment_version: model.deployment_version,
        deployment_signature: model.deployment_signature.to_vec(),
    }
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadAiModelsRequest,
) -> Result<Response<wire::ReadAiModelsResponse>, Status> {
    use wire::read_ai_models_response::Result as R;
    let target = route(required(request.route.clone(), "AI model catalog route")?)?;
    let absolute = time(required(request.absolute_deadline, "AI model catalog deadline")?)?;
    let kind = request.kind.map(kind_from_wire).transpose()?;
    let query = Query {
        tenant: request.tenant.clone(),
        principal: request.principal.clone(),
        name: request.name.clone(),
        manage: request.manage,
        kind,
    };
    if !query.valid() {
        return Err(invalid("invalid AI model criteria"));
    }
    let result = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let selected = service
            .root
            .read_ai_models(target, query, certificate, deadline, service.clock.clone())
            .await?;
        let result = match selected.value {
            AiModelDirectory::Capacity => R::Unavailable(wire::SourceAuthorityUnavailable {
                reason: wire::source_authority_unavailable::Reason::Capacity as i32,
            }),
            AiModelDirectory::Complete { models } => R::Page(wire::AiModelsPage {
                selection: Some(request),
                applied: Some(wire_log(selected.applied)),
                observed_at: Some(wire_time(selected.observed)),
                observation_expires_at: Some(wire_time(selected.expires_at)),
                models: models.into_iter().map(row).collect(),
            }),
        };
        selected.publication.check(service.clock.as_ref())?;
        Ok(result)
    }
    .await
    .unwrap_or_else(|e: ReadFailure| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadAiModelsResponse {
        result: Some(result),
    }))
}
