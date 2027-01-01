// SPDX-License-Identifier: Apache-2.0
//! No owner expansion is available on the public SHOW/RUN reader.
use super::*;
use meta_protocol::{
    rpc::read_write_quality_rules_response::Result as GateReply,
    source::{
        publication::DdlExecutionOwner,
        quality::{WriteQualityQuery, MAX_RULE_PAGE},
    },
};

fn decode_gate(request: &wire::ReadWriteQualityRulesRequest) -> Result<WriteQualityQuery, Status> {
    let (scope, page) = decode(required(
        request.selection.clone(),
        "write quality selection",
    )?)?;
    if page.limit != MAX_RULE_PAGE
        || page.exact_name.is_some()
        || page.after_name.is_some()
        || page.expected_rule_revision.is_some()
    {
        return Err(invalid("write quality requires the whole table"));
    }
    let value = WriteQualityQuery {
        scope,
        owner: DdlExecutionOwner {
            execution_id: request.execution_id.clone(),
            owner_id: request.owner_id.clone(),
            owner_incarnation: request.owner_incarnation.clone(),
            fence: request.fencing_token,
            coordinator_certificate_sha256: request
                .coordinator_certificate_sha256
                .as_slice()
                .try_into()
                .map_err(|_| invalid("coordinator certificate"))?,
            coordinator_enrollment_revision: request.coordinator_enrollment_revision,
        },
        acceptance_sha256: request
            .acceptance_sha256
            .as_slice()
            .try_into()
            .map_err(|_| invalid("write admission"))?,
        commit_fingerprint: request
            .commit_fingerprint
            .as_slice()
            .try_into()
            .map_err(|_| invalid("write commitment"))?,
        expected_head_revision: request.expected_head_revision,
    };
    value
        .statement_sha256()
        .map_err(|_| invalid("write quality binding"))?;
    Ok(value)
}

pub(in crate::source) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadWriteQualityRulesRequest,
) -> Result<Response<wire::ReadWriteQualityRulesResponse>, Status> {
    let binding = decode_gate(&request)?;
    let selection = required(request.selection.as_ref(), "write quality selection")?;
    let route = route(required(selection.route.clone(), "exact source route")?)?;
    let absolute = time(required(
        selection.absolute_deadline,
        "write quality deadline",
    )?)?;
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_write_quality_rules(
                route,
                binding.clone(),
                certificate,
                deadline,
                service.clock.clone(),
            )
            .await?;
        if read.value.next_name.is_some() || read.value.rows.len() > MAX_RULE_PAGE as usize {
            return Err(ReadFailure::Unavailable);
        }
        let mut rows = Vec::with_capacity(read.value.rows.len());
        for row in read.value.rows {
            if !row.owner.matches(&binding.scope.target) {
                return Err(ReadFailure::PermissionDenied);
            }
            rows.push(wire::WriteQualityRule {
                principal: row.principal.clone(),
                rule: Some(wire_rule(row)),
            });
        }
        let response = wire::ReadWriteQualityRulesResponse {
            result: Some(GateReply::Observation(wire::WriteQualityRulesObservation {
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                selection: Some(request),
                rule_revision: read.value.rule_revision,
                rows,
            })),
        };
        if prost::Message::encoded_len(&response) > QUALITY_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|error| wire::ReadWriteQualityRulesResponse {
        result: Some(GateReply::Unavailable(failure(error))),
    });
    Ok(Response::new(response))
}
