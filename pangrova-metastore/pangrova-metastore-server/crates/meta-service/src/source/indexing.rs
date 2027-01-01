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

fn project(row: Entry, active_revision: Option<u64>) -> wire::IndexDefinitionObservation {
    let def = row.definition;
    wire::IndexDefinitionObservation {
        active_revision,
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
    let detail = match (request.publication_index, request.publication_generation) {
        (Some(index), Some(generation))
            if generation <= i32::MAX as u32
                && index.len() == 16
                && index.iter().any(|v| *v != 0) =>
        {
            Some(meta_protocol::source::indexing::build::Id {
                index: index.try_into().map_err(|_| invalid("index UUID"))?,
                generation,
            })
        }
        (None, None) => None,
        _ => return Err(invalid("index generation selector")),
    };
    if request.retained_generation.is_some_and(|v| !v || detail.is_none()) {
        return Err(invalid("retained history requires an exact generation"));
    }
    let reference=request.index_reference_candidate.as_deref().map(meta_protocol::source::indexing::reference::observation::Lookup::decode)
        .transpose().map_err(|_|invalid("exact index reference START"))?;
    if reference.as_ref().is_some_and(|r|detail.as_ref()!=Some(&r.id)||request.retained_generation.is_some()){
        return Err(invalid("conflicting exact index reference selector"));
    }
    let reference_base=request.index_reference_base.as_deref().map(meta_protocol::source::indexing::reference::base::Lookup::decode)
        .transpose().map_err(|_|invalid("exact index reference writer"))?;
    if reference_base.as_ref().is_some_and(|r|detail.as_ref()!=Some(&r.id)||reference.is_some()||request.retained_generation.is_some()){
        return Err(invalid("conflicting original index reference writer selector"));
    }
    let query = Query {
        reference_base,reference,
        retained: request.retained_generation==Some(true),
        detail,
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
                rows: read
                    .value
                    .rows
                    .into_iter()
                    .map(|row| {
                        let current = read
                            .value
                            .active
                            .iter()
                            .find(|h| h.id.index == row.identity.index_id)
                            .map(|h| h.revision);
                        project(row, current)
                    })
                    .collect(),
                retained_index_reference:read.value.retention.as_ref().and_then(|r|r.reference.clone()),
                index_reference_base:read.value.reference_base,index_reference_candidate:read.value.reference,
                native_generation: read.value.native.map(|p| wire::NativeIndexGenerationObservation{
                    index_id:p.id.index.to_vec(),generation:p.id.generation,job_id:p.job,original_sha256:p.original.to_vec(),
                    declaration_revision:p.issued,publication_revision:p.published,manifest_sha256:p.manifest.to_vec(),
                    reports_sha256:p.reports.to_vec(),published_at:Some(wire_time(p.at)),
                }),
                publication: match read.value.publication {
                    None => None,
                    Some(p) => Some(wire::IndexPublicationObservation {
                        declaration_dropped: read.value.retention.as_ref().map(|r|r.dropped),
                        current_generation: read.value.retention.as_ref().map(|r|r.current_generation),
                        source_protected_through: read.value.retention.as_ref().and_then(|r|r.source_through).map(wire_time),
                        publication_body: p.body().map_err(|_| ReadFailure::Unavailable)?,
                        revision: p.revision,
                        published_at: Some(wire_time(p.at)),
                        active: read
                            .value
                            .active
                            .iter()
                            .any(|v| v.id == p.intent.id && v.revision == p.revision),
                    }),
                },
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
