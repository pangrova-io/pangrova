// SPDX-License-Identifier: Apache-2.0
//! Bounded current publication directory. The transport actor and every source
//! are checked under the same authoritative ACL and applied cut.
use super::{codec::failure, transport::SEMANTIC_RESPONSE_BYTES, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    rpc as wire,
    source::materialization::{MaterializationHead, PublicationQuery},
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};
use wire::read_materialization_publications_response::Result as Reply;

fn project(head: MaterializationHead) -> Result<wire::MaterializationHead, ReadFailure> {
    let reference = head
        .publication_reference()
        .map_err(|_| ReadFailure::Unavailable)?;
    Ok(wire::MaterializationHead {
        catalog: head.id.name.catalog,
        catalog_incarnation: head.id.catalog_incarnation,
        schema: head.id.name.schema,
        name: head.id.name.table,
        generation_id: head.id.generation_id.to_vec(),
        definition_revision: head.definition_revision,
        suspended: Some(head.suspended),
        published_at: Some(wire_time(head.published_at)),
        canonical_publication_ref: reference,
        sources: head
            .sources
            .into_iter()
            .map(|source| wire::MaterializationSourceTable {
                catalog: source.catalog,
                catalog_incarnation: source.catalog_incarnation,
                schema: source.schema,
                table: source.table,
                table_uuid: source.table_uuid.to_vec(),
            })
            .collect(),
    })
}

fn declaration(
    row: meta_protocol::source::materialization::Declaration,
) -> Result<wire::MaterializationDeclaration, ReadFailure> {
    let reference = row.reference().map_err(|_| ReadFailure::Unavailable)?;
    let identity = row.identity;
    Ok(wire::MaterializationDeclaration {
        catalog: identity.name.catalog,
        catalog_incarnation: identity.catalog_incarnation,
        catalog_revision: identity.catalog_revision,
        schema: identity.name.schema,
        name: identity.name.table,
        incarnation: identity.incarnation.to_vec(),
        epoch: Some(row.epoch),
        suspended: Some(row.suspended),
        created_at: Some(wire_time(row.created)),
        updated_at: Some(wire_time(row.updated)),
        active: row.active.map(|active| wire::MaterializationGeneration {
            generation_id: active.id.to_vec(),
            revision: active.revision,
            published_at: Some(wire_time(active.published_at)),
        }),
        canonical_definition_ref: reference,
        dynamic_table: Some(identity.dynamic_table),
        sources: identity
            .sources
            .into_iter()
            .map(|source| wire::MaterializationSourceTable {
                catalog: source.catalog,
                catalog_incarnation: source.catalog_incarnation,
                schema: source.schema,
                table: source.table,
                table_uuid: source.table_uuid.to_vec(),
            })
            .collect(),
    })
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadMaterializationPublicationsRequest,
) -> Result<Response<wire::ReadMaterializationPublicationsResponse>, Status> {
    let target = route(required(request.route, "exact source route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "exact publication deadline",
    )?)?;
    let query = PublicationQuery {
        tenant: request.tenant,
        principal: request.principal,
        authorization_revision: request.expected_authorization_revision,
        minimum_publication_revision: request.minimum_publication_revision,
    };
    query
        .validate()
        .map_err(|_| invalid("bounded publication directory"))?;
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_materialization_publications(
                target,
                query.clone(),
                certificate,
                deadline,
                service.clock.clone(),
            )
            .await?;
        let response = wire::ReadMaterializationPublicationsResponse {
            result: Some(Reply::Observation(wire::MaterializationDirectory {
                route: Some(wire_route(read.route)),
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                tenant: query.tenant,
                principal: query.principal,
                authorization_revision: query.authorization_revision,
                publication_revision: read.value.revision,
                declarations: read
                    .value
                    .declarations
                    .into_iter()
                    .map(declaration)
                    .collect::<Result<_, _>>()?,
                rows: read
                    .value
                    .rows
                    .into_iter()
                    .map(project)
                    .collect::<Result<_, _>>()?,
            })),
        };
        if prost::Message::encoded_len(&response) > SEMANTIC_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|error| wire::ReadMaterializationPublicationsResponse {
        result: Some(Reply::Unavailable(failure(error))),
    });
    Ok(Response::new(response))
}
