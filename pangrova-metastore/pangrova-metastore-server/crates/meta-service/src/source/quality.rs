// SPDX-License-Identifier: Apache-2.0
//! Coordinator-only reads of the selected principal's rule definitions.
pub(super) mod gate;
pub(super) mod result;
pub(super) mod schedule;
use super::{codec::failure, transport::QUALITY_RESPONSE_BYTES, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    rpc::{self as wire, read_quality_rules_response::Result as Reply},
    source::quality::{
        QualityPageQuery, QualityRead, QualityRule, QualityScope, QualitySelector, QualityTarget,
    },
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

fn decode(
    request: wire::ReadQualityRulesRequest,
) -> Result<(QualityScope, QualityPageQuery), Status> {
    if request.resolve_table_identity {
        return Err(invalid("table resolution cannot select rule rows"));
    }
    let scope = QualityScope {
        target: QualityTarget {
            tenant: request.tenant,
            catalog: request.catalog,
            catalog_incarnation: request.catalog_incarnation,
            schema: request.schema,
            table: request.table,
            table_uuid: request
                .table_uuid
                .try_into()
                .map_err(|_| invalid("native table UUID"))?,
        },
        principal: request.principal,
        authorization_revision: request.expected_authorization_revision,
        catalog_revision: request.catalog_revision,
    };
    let query = QualityPageQuery {
        exact_name: request.exact_name,
        after_name: request.after_name,
        expected_rule_revision: request.expected_rule_revision,
        limit: request.limit,
    };
    scope
        .validate()
        .map_err(|_| invalid("quality rule scope"))?;
    query.validate().map_err(|_| invalid("quality rule page"))?;
    Ok((scope, query))
}

fn selector(request: wire::ReadQualityRulesRequest) -> Result<QualitySelector, Status> {
    if !request.resolve_table_identity {
        let (scope, page) = decode(request)?;
        return Ok(QualitySelector::Page(scope, page));
    }
    if !request.table_uuid.is_empty()
        || request.limit != 0
        || request.after_name.is_some()
        || request.expected_rule_revision.is_some()
        || request.exact_name.is_some()
    {
        return Err(invalid("table resolution requires only an authorized name"));
    }
    let query = QualitySelector::Resolve {
        name: meta_protocol::source::acl::TableIdentity {
            tenant: request.tenant,
            catalog: request.catalog,
            schema: request.schema,
            table: request.table,
        },
        incarnation: request.catalog_incarnation,
        catalog_revision: request.catalog_revision,
        principal: request.principal,
        authorization_revision: request.expected_authorization_revision,
    };
    query
        .validate()
        .map_err(|_| invalid("invalid quality table identity"))?;
    Ok(query)
}

fn wire_rule(row: QualityRule) -> wire::QualityRuleObservation {
    let definition = row.definition;
    wire::QualityRuleObservation {
        rule_id: row.owner.rule_id,
        rule_name: definition.name,
        expression: definition.expression,
        severity: definition.severity as u32,
        message: definition.message,
        schedule: definition.schedule,
        created_at: Some(wire_time(row.created_at)),
    }
}

fn project(
    scope: &QualityScope,
    page: QualityRead,
) -> Result<Vec<wire::QualityRuleObservation>, ReadFailure> {
    page.rows
        .into_iter()
        .map(|row| {
            if row.principal != scope.principal || !row.owner.matches(&scope.target) {
                return Err(ReadFailure::PermissionDenied);
            }
            Ok(wire_rule(row))
        })
        .collect()
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    mut request: wire::ReadQualityRulesRequest,
) -> Result<Response<wire::ReadQualityRulesResponse>, Status> {
    let route = route(required(request.route.take(), "exact source route")?)?;
    let absolute = time(required(
        request.absolute_deadline.take(),
        "quality rule deadline",
    )?)?;
    let query = selector(request)?;
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_quality_rules(route, query, certificate, deadline, service.clock.clone())
            .await?;
        let scope = read.value.scope.clone();
        let rule_revision = read.value.rule_revision;
        let next_name = read.value.next_name.clone();
        let rows = project(&scope, read.value)?;
        let target = scope.target;
        let response = wire::ReadQualityRulesResponse {
            result: Some(Reply::Observation(wire::QualityRulesObservation {
                route: Some(wire_route(read.route)),
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                tenant: target.tenant,
                principal: scope.principal,
                catalog: target.catalog,
                catalog_incarnation: target.catalog_incarnation,
                catalog_revision: scope.catalog_revision,
                schema: target.schema,
                table: target.table,
                table_uuid: target.table_uuid.to_vec(),
                authorization_revision: scope.authorization_revision,
                rule_revision,
                rows,
                next_name,
            })),
        };
        if prost::Message::encoded_len(&response) > QUALITY_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|error| wire::ReadQualityRulesResponse {
        result: Some(Reply::Unavailable(failure(error))),
    });
    Ok(Response::new(response))
}
