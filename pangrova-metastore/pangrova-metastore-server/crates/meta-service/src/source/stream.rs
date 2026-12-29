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
        for definition in v.value {
            let h = definition.head;
            let enrollment = definition.enrollment.map(|row| wire::StreamEnrollment {
                provider: row.provider,
                incarnation: row.incarnation,
                partitions: row
                    .partitions
                    .into_iter()
                    .map(|p| wire::StreamInitialOffset {
                        topic: p.topic,
                        partition: p.partition,
                        begin: p.begin,
                        end: p.end,
                        origin: u32::from(p.origin),
                        next: p.next,
                    })
                    .collect(),
                watermark: row.watermark.map(|w| wire::StreamWatermarkPolicy {
                    policy_id: w.policy_id.to_vec(),
                    seconds: w.seconds,
                    nanos: w.nanos,
                }),
            });
            let original = h.reference().map_err(|_| ReadFailure::Unavailable)?;
            let id = h.identity;
            rows.push(wire::StreamDefinitionRecord {
                progress: definition.progress.map(|row| wire::StreamCommitProgress {
                    table_uuid: row.table_uuid.to_vec(),
                    commit_fingerprint: row.fingerprint.to_vec(),
                    applied_revision: row.applied,
                    points: row
                        .points
                        .into_iter()
                        .map(|point| wire::StreamPartitionProgress {
                            topic: point.topic,
                            partition: point.partition,
                            next: point.next,
                            maximum: point.maximum.map(wire_time),
                        })
                        .collect(),
                    blocked: row.blocked,
                    frontier: row.frontier.map(wire_time),
                }),
                enrollment,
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

pub(super) async fn running(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadRunningStreamsRequest,
) -> Result<Response<wire::ReadRunningStreamsResponse>, Status> {
    use wire::read_running_streams_response::Result as R;
    let target = route(required(request.route.clone(), "running streams route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "running streams deadline",
    )?)?;
    let query = meta_protocol::source::stream::RunningQuery {
        holder: crate::registry::fence(required(request.holder.clone(), "maintenance process")?)?,
        term: required(request.epoch, "maintenance term")?,
        after: request
            .after
            .as_deref()
            .map(|id| id.try_into().map_err(|_| invalid("stream cursor")))
            .transpose()?,
    };
    if query.term <= 0
        || query.after == Some([0; 16])
        || target.scope_id != meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
    {
        return Err(invalid("invalid running stream selection"));
    }
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_running_streams(target, query, certificate, d, service.clock.clone())
            .await?;
        let streams = v
            .value
            .streams
            .into_iter()
            .map(|(id, epoch)| wire::RunningStream {
                tenant: id.subject.tenant,
                principal: id.subject.principal,
                name: id.name,
                checkpoint: id.checkpoint.to_vec(),
                epoch,
            })
            .collect();
        let page = wire::RunningStreamPage {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            authorization_revision: v.value.revision,
            streams,
            next: v.value.next.map(|id| id.to_vec()),
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Page(page))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadRunningStreamsResponse {
        result: Some(result),
    }))
}
