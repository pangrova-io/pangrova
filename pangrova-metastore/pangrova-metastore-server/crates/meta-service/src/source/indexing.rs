// SPDX-License-Identifier: Apache-2.0
//! Show only declarations on the selected live table. Builder identities stay private.
use super::{codec::failure, transport::SEMANTIC_RESPONSE_BYTES, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    rpc as wire,
    source::{
        acl::TableIdentity,
        indexing::{Entry, Query},
    },
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};
use wire::read_index_directory_response::Result as Reply;

fn project(row: Entry) -> wire::IndexDefinitionObservation {
    let def = row.definition;
    wire::IndexDefinitionObservation {
        index_id: row.identity.index_id.to_vec(),
        name: def.name,
        index_type: u32::from(def.kind),
        columns: def.columns,
        properties: def
            .properties
            .into_iter()
            .map(|(name, value)| wire::IndexProperty { name, value })
            .collect(),
        source_snapshot: Some(wire::IcebergInputSnapshot {
            head_revision: Some(def.snapshot.head_revision),
            snapshot_id: Some(def.snapshot.snapshot_id),
            head_sha256: def.snapshot.head_sha256.to_vec(),
        }),
        generation: Some(row.identity.generation),
        created_at: Some(wire_time(row.created)),
        updated_at: Some(wire_time(row.updated)),
    }
}
pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadIndexDirectoryRequest,
) -> Result<Response<wire::ReadIndexDirectoryResponse>, Status> {
    let target = route(required(request.route, "exact source route")?)?;
    let absolute = time(required(request.absolute_deadline, "index read deadline")?)?;
    let query = Query {
        name: TableIdentity {
            tenant: request.tenant,
            catalog: request.catalog,
            schema: request.schema,
            table: request.table,
        },
        principal: request.principal,
        catalog_revision: request.catalog_revision,
        catalog_incarnation: request.catalog_incarnation,
        authorization_revision: request.authorization_revision,
    };
    if query.catalog_revision == 0
        || query.authorization_revision == 0
        || query.principal.trim().is_empty()
        || query.principal.len() > 1024
        || [
            &query.name.tenant,
            &query.name.catalog,
            &query.name.schema,
            &query.name.table,
            &query.catalog_incarnation,
        ]
        .iter()
        .any(|v| {
            v.len() > 256
                || v.trim().is_empty()
                || v.as_str() == "*"
                || v.chars().any(char::is_control)
        })
    {
        return Err(invalid("index directory identity"));
    }
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_index_directory(
                target,
                query.clone(),
                certificate,
                deadline,
                service.clock.clone(),
            )
            .await?;
        let response = wire::ReadIndexDirectoryResponse {
            result: Some(Reply::Observation(wire::IndexDirectoryObservation {
                route: Some(wire_route(read.route)),
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                tenant: query.name.tenant,
                principal: query.principal,
                authorization_revision: query.authorization_revision,
                catalog: query.name.catalog,
                catalog_incarnation: query.catalog_incarnation,
                catalog_revision: query.catalog_revision,
                schema: query.name.schema,
                table: query.name.table,
                table_uuid: read.value.table_uuid.to_vec(),
                directory_revision: Some(read.value.revision),
                rows: read.value.rows.into_iter().map(project).collect(),
            })),
        };
        if prost::Message::encoded_len(&response) > SEMANTIC_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|e| wire::ReadIndexDirectoryResponse {
        result: Some(Reply::Unavailable(failure(e))),
    });
    Ok(Response::new(response))
}
