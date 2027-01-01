// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::source::embedding::EmbeddingDirectory;
use meta_protocol::{
    rpc as wire,
    source::embedding::{Model, Query},
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

fn row(model: Model) -> wire::EmbeddingModelRevision {
    wire::EmbeddingModelRevision {
        tenant: model.tenant,
        name: model.name,
        incarnation: model.incarnation.to_vec(),
        version: model.version,
        provider: model.provider,
        endpoint: model.endpoint,
        credential_reference: model.credential_reference,
        dimension: model.dimension,
        query_prefix: model.query_prefix,
        document_prefix: model.document_prefix,
        max_batch: model.max_batch,
        max_rps: model.max_rps,
        deployment_version: model.deployment_version,
        deployment_signature: model.deployment_signature.to_vec(),
    }
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadEmbeddingModelsRequest,
) -> Result<Response<wire::ReadEmbeddingModelsResponse>, Status> {
    use wire::read_embedding_models_response::Result as R;
    let target = route(required(request.route.clone(), "embedding catalog route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "embedding catalog deadline",
    )?)?;
    let query = Query {
        tenant: request.tenant.clone(),
        principal: request.principal.clone(),
        name: request.name.clone(),
        manage: request.manage,
    };
    if !query.valid() {
        return Err(invalid("invalid embedding model criteria"));
    }
    let result = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let selected = service
            .root
            .read_embedding_models(target, query, certificate, deadline, service.clock.clone())
            .await?;
        let result = match selected.value {
            EmbeddingDirectory::Capacity => R::Unavailable(wire::SourceAuthorityUnavailable {
                reason: wire::source_authority_unavailable::Reason::Capacity as i32,
            }),
            EmbeddingDirectory::Complete {
                models,
                managed_iceberg_reference,
            } => R::Page(wire::EmbeddingModelsPage {
                managed_iceberg_reference,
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
    Ok(Response::new(wire::ReadEmbeddingModelsResponse {
        result: Some(result),
    }))
}
