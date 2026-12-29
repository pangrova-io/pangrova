// SPDX-License-Identifier: Apache-2.0
//! Point reads carry only a bounded committed reference, never measurement bytes.
use super::*;
use meta_protocol::source::quality::{QualityResultQuery, QualityResultState};
use wire::{
    quality_result_observation::State, read_quality_result_response::Result as ResultReply,
};

fn decode(r: &wire::ReadQualityResultRequest) -> Result<QualityResultQuery, Status> {
    let query = QualityResultQuery {
        scope: QualityScope {
            target: QualityTarget {
                tenant: r.tenant.clone(),
                catalog: r.catalog.clone(),
                catalog_incarnation: r.catalog_incarnation.clone(),
                schema: r.schema.clone(),
                table: r.table.clone(),
                table_uuid: r
                    .table_uuid
                    .as_slice()
                    .try_into()
                    .map_err(|_| invalid("native table UUID"))?,
            },
            principal: r.principal.clone(),
            authorization_revision: r.expected_authorization_revision,
            catalog_revision: r.catalog_revision,
        },
        execution_id: r.execution_id.clone(),
        rule_id: r.rule_id,
        write_measurement: r.write_measurement,
    };
    query
        .validate()
        .map_err(|_| invalid("quality result selector"))?;
    Ok(query)
}

pub(in crate::source) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadQualityResultRequest,
) -> Result<Response<wire::ReadQualityResultResponse>, Status> {
    let route = route(required(request.route.clone(), "exact source route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "quality result deadline",
    )?)?;
    let query = decode(&request)?;
    let result = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_quality_result(route, query, certificate, deadline, service.clock.clone())
            .await?;
        let state = match read.value.state {
            QualityResultState::Absent => State::Absent(true),
            QualityResultState::Pending(revision) => State::PendingRevision(revision),
            QualityResultState::WriteMeasurement {
                rule_revision,
                committed_revision,
                committed_at,
                total_rows,
                failed_rows,
            } => State::WriteMeasurement(wire::QualityWriteMeasurement {
                rule_revision,
                committed_revision,
                committed_at: Some(wire_time(committed_at)),
                total_rows: Some(total_rows),
                failed_rows: Some(failed_rows),
            }),
            QualityResultState::Committed {
                receipt,
                canonical_object_ref,
                acceptance_sha256,
                source_sha256,
                rule_revision,
                rule_ids,
            } => State::Committed(wire::CommittedQualityResult {
                receipt: Some(crate::source::codec::receipt(*receipt)?),
                canonical_object_ref,
                acceptance_sha256: acceptance_sha256.to_vec(),
                source_sha256: source_sha256.to_vec(),
                rule_revision,
                rule_ids,
            }),
            QualityResultState::Unavailable => return Err(ReadFailure::Unavailable),
        };
        let response = wire::ReadQualityResultResponse {
            result: Some(ResultReply::Observation(wire::QualityResultObservation {
                route: Some(wire_route(read.route)),
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                selection: Some(request),
                state: Some(state),
            })),
        };
        if prost::Message::encoded_len(&response) > super::super::transport::ORDINARY_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|error| wire::ReadQualityResultResponse {
        result: Some(ResultReply::Unavailable(failure(error))),
    });
    Ok(Response::new(result))
}
