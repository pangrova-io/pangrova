// SPDX-License-Identifier: Apache-2.0
//! Only the authenticated maintenance holder may inspect a timer page.
//! Nothing in this observation authorizes a query or an execution.
use super::{
    failure, invalid, required, route, time, wire_log, wire_route, wire_rule, wire_time,
    ReadDeadline, ReadFailure, Response, SourceAuthorityService, Status, QUALITY_RESPONSE_BYTES,
};
use crate::registry::{fence, wire_coordinator_fence};
use meta_protocol::{
    command::{InstantValue, MetaScopeRoute},
    root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE,
    rpc::{self as wire, read_scheduled_quality_rules_response::Result as Reply},
    source::quality::{QualityScheduleQuery, QualityScheduleRead},
    storage::PersistedLogId,
};

fn decode(
    request: wire::ReadScheduledQualityRulesRequest,
) -> Result<(MetaScopeRoute, InstantValue, QualityScheduleQuery), Status> {
    let route = route(required(request.route, "schedule route")?)?;
    if route.scope_id != SECURITY_SOURCE_PUBLICATION_SCOPE {
        return Err(invalid("schedule source scope"));
    }
    let deadline = time(required(request.absolute_deadline, "schedule deadline")?)?;
    let query = QualityScheduleQuery {
        holder: fence(required(request.holder, "schedule holder")?)?,
        epoch: required(request.epoch, "maintenance epoch")?,
        after: required(request.after, "schedule cursor")?,
        through: request.through,
        limit: required(request.limit, "schedule limit")?,
    };
    query.validate().map_err(|_| invalid("schedule interval"))?;
    Ok((route, deadline, query))
}

fn project(
    query: QualityScheduleQuery,
    page: QualityScheduleRead,
    route: MetaScopeRoute,
    applied: PersistedLogId,
    observed: InstantValue,
    expires_at: InstantValue,
) -> Result<wire::ReadScheduledQualityRulesResponse, ReadFailure> {
    let ids = &page.observed_ids;
    let last = match query.through {
        None => 0,
        Some(end) if ids.len() < query.limit as usize => end,
        Some(_) => *ids.last().ok_or(ReadFailure::Unavailable)?,
    };
    if observed >= expires_at
        || expires_at > page.valid_through
        || page.horizon != query.through.unwrap_or(applied.index)
        || page.horizon > applied.index
        || page.last_visited != last
        || ids.len() > query.limit as usize
        || page.rows.len() > ids.len()
        || ids.first().is_some_and(|id| *id <= query.after)
        || ids.last().is_some_and(|id| *id > last)
        || ids.windows(2).any(|w| w[0] >= w[1])
        || page.authorization_revision == 0
    {
        return Err(ReadFailure::Unavailable);
    }
    let mut previous = query.after;
    let mut rows = Vec::with_capacity(page.rows.len());
    for row in page.rows {
        let id = row.rule.owner.rule_id;
        if id <= previous
            || ids.binary_search(&id).is_err()
            || !row.rule.owner.matches(&row.target)
            || row.rule.owner.catalog_revision > row.catalog_revision
            || row.rule.definition.schedule.is_none()
            || row.rule.created_at > observed
        {
            return Err(ReadFailure::Unavailable);
        }
        previous = id;
        rows.push(wire::ScheduledQualityRule {
            tenant: row.target.tenant,
            principal: row.rule.principal.clone(),
            catalog: row.target.catalog,
            catalog_incarnation: row.target.catalog_incarnation,
            catalog_revision: row.catalog_revision,
            schema: row.target.schema,
            table: row.target.table,
            table_uuid: row.target.table_uuid.to_vec(),
            rule: Some(wire_rule(row.rule)),
        });
    }
    let response = wire::ReadScheduledQualityRulesResponse {
        result: Some(Reply::Observation(wire::ScheduledQualityRulesObservation {
            route: Some(wire_route(route)),
            applied: Some(wire_log(applied)),
            observed_at: Some(wire_time(observed)),
            observation_expires_at: Some(wire_time(expires_at)),
            holder: Some(wire_coordinator_fence(query.holder)),
            epoch: Some(query.epoch),
            after: Some(query.after),
            horizon: Some(page.horizon),
            last_visited: Some(page.last_visited),
            observed_ids: page.observed_ids,
            rows,
            authorization_revision: Some(page.authorization_revision),
        })),
    };
    if prost::Message::encoded_len(&response) > QUALITY_RESPONSE_BYTES {
        return Err(ReadFailure::Unavailable);
    }
    Ok(response)
}

pub(in crate::source) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadScheduledQualityRulesRequest,
) -> Result<Response<wire::ReadScheduledQualityRulesResponse>, Status> {
    let (route, absolute, query) = decode(request)?;
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_scheduled_quality_rules(
                route,
                query.clone(),
                certificate,
                deadline,
                service.clock.clone(),
            )
            .await?;
        let response = project(
            query,
            read.value,
            read.route,
            read.applied,
            read.observed,
            read.expires_at,
        )?;
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|error| wire::ReadScheduledQualityRulesResponse {
        result: Some(Reply::Unavailable(failure(error))),
    });
    Ok(Response::new(response))
}

#[cfg(test)]
mod tests;
