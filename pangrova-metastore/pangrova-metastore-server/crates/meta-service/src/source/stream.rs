// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::{
    rpc as wire,
    source::{session::SqlOwner, stream::StreamQuery},
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadStreamDefinitionsRequest,
) -> Result<Response<wire::ReadStreamDefinitionsResponse>, Status> {
    use wire::read_stream_definitions_response::Result as R;
    let target = route(required(request.route.clone(), "stream definitions route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "stream definitions deadline",
    )?)?;
    let query = StreamQuery {
        subject: SqlOwner {
            tenant: request.tenant.clone(),
            principal: request.principal.clone(),
        },
        revision: request.authorization_revision,
        name: request.name.clone(),
    };
    if !query.valid() {
        return Err(invalid("invalid stream selection"));
    }
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_stream_definitions(target, query, certificate, d, service.clock.clone())
            .await?;
        let mut rows = Vec::with_capacity(v.value.len());
        for h in v.value {
            let original = h.reference().map_err(|_| ReadFailure::Unavailable)?;
            let id = h.identity;
            rows.push(wire::StreamDefinitionRecord {
                name: id.name,
                checkpoint: id.checkpoint.to_vec(),
                epoch: h.epoch,
                suspended: h.suspended,
                catalog: id.table.catalog,
                schema: id.table.schema,
                table: id.table.table,
                original,
                created_at: Some(wire_time(h.created)),
                updated_at: Some(wire_time(h.updated)),
            });
        }
        let page = wire::StreamDefinitionPage {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            rows,
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Page(page))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadStreamDefinitionsResponse {
        result: Some(result),
    }))
}
