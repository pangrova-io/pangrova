// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::rpc as wire;
use meta_protocol::source::compaction::Query;
use meta_raft::replica::ReadDeadline;
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadCompactionPageRequest,
) -> Result<Response<wire::ReadCompactionPageResponse>, Status> {
    use wire::read_compaction_page_response::Result as R;
    let target = route(required(request.route.clone(), "compaction page route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "compaction page deadline",
    )?)?;
    let query = Query {
        id: meta_protocol::source::compaction::PageId {
            table: request
                .table_id
                .as_slice()
                .try_into()
                .map_err(|_| invalid("table identity"))?,
            run: request
                .run_id
                .as_slice()
                .try_into()
                .map_err(|_| invalid("run identity"))?,
            epoch: request.epoch as i64,
            ordinal: request.page_ordinal,
        },
        group: request.group_ordinal,
        objects: request.object_ledger,
        paimon_part: request.paimon_part,
        lance_part: request.lance_part,
        preparation_kind: request.preparation_kind,
    };
    query
        .id
        .key(1, query.group)
        .map_err(|_| invalid("compaction coordinates"))?;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_compaction_page(target, query, certificate, d, service.clock.clone())
            .await?;
        let page = wire::CompactionPageObservation {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            original: v.value,
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(page))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadCompactionPageResponse {
        result: Some(result),
    }))
}
