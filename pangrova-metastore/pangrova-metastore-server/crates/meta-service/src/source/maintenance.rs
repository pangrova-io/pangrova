// SPDX-License-Identifier: Apache-2.0
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::rpc as wire;
use meta_protocol::source::maintenance::Query;
use meta_raft::replica::ReadDeadline;
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadTableMaintenanceRequest,
) -> Result<Response<wire::ReadTableMaintenanceResponse>, Status> {
    use wire::read_table_maintenance_response::Result as R;
    let target = route(required(request.route.clone(), "maintenance page route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "maintenance page deadline",
    )?)?;
    use wire::read_table_maintenance_request::Lookup;
    let id = |v: Vec<u8>| v.try_into().map_err(|_| invalid("maintenance UUID"));
    let query = match required(request.lookup.clone(), "maintenance selection")? {
        Lookup::RunId(v) if request.limit.is_none() => Query::Run(id(v)?),
        Lookup::WorkerRunId(v) if request.limit.is_none() => Query::WorkerStatus(id(v)?),
        Lookup::PolicyTableId(v) if request.limit.is_none() => Query::Policy(id(v)?),
        Lookup::SummaryTableId(v) if request.limit.is_none() => Query::Summary(id(v)?),
        Lookup::NativeIndexRetirement(v) if request.limit.is_none() && v.first()==Some(&3)=>Query::NativeIndexSealedAudit(
            meta_protocol::source::indexing::retire::discovery::Audit::decode(&v).map_err(|_|invalid("sealed original index audit"))?),
        Lookup::NativeIndexRetirement(v) if request.limit.is_none() && v.first()==Some(&2) => Query::NativeIndexRetirementDiscovery(
            meta_protocol::source::indexing::retire::discovery::Search::decode(&v).map_err(|_|invalid("original retirement discovery deployment"))?),
        Lookup::NativeIndexRetirement(v) if request.limit.is_none() => Query::NativeIndexRetirement(
            meta_protocol::source::indexing::drop_work::Lookup::decode(&v).map_err(|_|invalid("original Native retirement holder"))?),
        Lookup::AfterIndexCommit(v) => Query::IndexCommits(
            if v.is_empty() {None} else {Some(id(v)?)},
            request.limit.filter(|n|(1..=8).contains(n)).ok_or_else(|| invalid("index commit page"))?,
        ),
        Lookup::IndexCommitHolder(body) if request.limit.is_none() && body.starts_with(b"\xffTCH1")=>{
            if body.len()<22{return Err(invalid("known original text commit"));}let table=body[5..21].try_into().map_err(|_|invalid("original table UUID"))?;
            Query::TextCommitHolder(table,meta_protocol::source::indexing::build::Intent::decode_reconcile(&body[21..]).map_err(|_|invalid("original enrolled text holder"))?)
        }
        Lookup::IndexCommitHolder(body) if request.limit.is_none() => Query::IndexCommitHolder(
            meta_protocol::source::indexing::build::Intent::decode_reconcile(&body)
                .map_err(|_| invalid("original index commit holder"))?,
        ),
        Lookup::AfterRunId(v) => Query::Expired(
            if v.is_empty() { None } else { Some(id(v)?) },
            request
                .limit
                .filter(|n| (1..=64).contains(n))
                .ok_or_else(|| invalid("maintenance page"))?,
        ),
        _ => return Err(invalid("maintenance lookup")),
    };
    let retirement=matches!(&query,Query::NativeIndexRetirement(_)|Query::NativeIndexRetirementDiscovery(_)|Query::NativeIndexSealedAudit(_));
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_table_maintenance(target, query, certificate, d, service.clock.clone())
            .await?;
        let page = wire::TableMaintenanceObservation {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            native_index_retirement: if retirement{v.value.clone()}else{None},
            original: if retirement{None}else{v.value},
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(page))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadTableMaintenanceResponse {
        result: Some(result),
    }))
}
