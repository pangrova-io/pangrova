// SPDX-License-Identifier: Apache-2.0
//! Bounded current publication directory. The transport actor and every source
//! are checked under the same authoritative ACL and applied cut.
use super::{codec::failure, transport::SEMANTIC_RESPONSE_BYTES, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_route, wire_time};
use meta_protocol::{
    rpc as wire,
    source::materialization::{
        history, HistoryKind, HistoryQuery, MaterializationHead, PublicationQuery,
    },
};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};
use wire::read_materialization_publications_response::Result as Reply;

fn selection(
    q: &wire::MaterializationHistoryRequest,
    tenant: &str,
) -> Result<HistoryQuery, Status> {
    use wire::materialization_history_request::Kind;
    let kind = match q.kind() {
        Kind::Refresh => HistoryKind::Refresh,
        Kind::Gc => HistoryKind::Gc,
        _ => return Err(invalid("unsupported materialization history kind")),
    };
    let object = if q.catalog.is_empty() && q.schema.is_empty() && q.name.is_empty() {
        None
    } else {
        Some(meta_protocol::source::acl::TableIdentity {
            tenant: tenant.to_owned(),
            catalog: q.catalog.clone(),
            schema: q.schema.clone(),
            table: q.name.clone(),
        })
    };
    let query = HistoryQuery {
        kind,
        object,
        limit: q.limit as usize,
    };
    query
        .validate(tenant)
        .map_err(|_| invalid("invalid materialization history selection"))?;
    Ok(query)
}
fn attempt(row: history::RefreshHistory) -> Result<wire::MaterializationRefreshEvent, ReadFailure> {
    let state = match (row.kind, row.trigger, row.state) {
        (history::RefreshKind::Full, history::Trigger::Manual, history::AttemptState::Building) => {
            "BUILDING"
        }
        (
            history::RefreshKind::Full,
            history::Trigger::Manual,
            history::AttemptState::Published,
        ) => "PUBLISHED",
        _ => return Err(ReadFailure::Unavailable),
    };
    Ok(wire::MaterializationRefreshEvent {
        incarnation: row.object.incarnation.to_vec(),
        attempt_id: row.attempt_id.to_vec(),
        definition_revision: row.definition_revision,
        refresh_kind: "FULL".into(),
        trigger: "MANUAL".into(),
        state: state.into(),
        error_code: row.error_code,
        requesting: row.requesting,
        definer: row.definer,
        created_at: Some(wire_time(row.time.created)),
        updated_at: Some(wire_time(row.time.updated)),
    })
}

fn gc_event(row: history::GcHistory) -> Result<wire::MaterializationGcEvent, ReadFailure> {
    if row.decision != history::GcDecision::Defer || row.state != history::GcState::Pending {
        return Err(ReadFailure::Unavailable);
    }
    Ok(wire::MaterializationGcEvent {
        incarnation: row.object.incarnation.to_vec(),
        entry_id: row.entry_id.to_vec(),
        generation_id: row.generation_id.to_vec(),
        decision: "DEFER".into(),
        state: "PENDING".into(),
        evidence: row.evidence,
        created_at: Some(wire_time(row.time.created)),
        updated_at: Some(wire_time(row.time.updated)),
    })
}

fn project(head: MaterializationHead) -> Result<wire::MaterializationHead, ReadFailure> {
    let reference = head
        .publication_reference()
        .map_err(|_| ReadFailure::Unavailable)?;
    Ok(wire::MaterializationHead {
        catalog: head.id.name.catalog,
        catalog_incarnation: head.id.catalog_incarnation,
        schema: head.id.name.schema,
        name: head.id.name.table,
        generation_id: head.id.generation_id.to_vec(),
        definition_revision: head.definition_revision,
        suspended: Some(head.suspended),
        published_at: Some(wire_time(head.published_at)),
        canonical_publication_ref: reference,
        sources: head
            .sources
            .into_iter()
            .map(|source| wire::MaterializationSourceTable {
                catalog: source.catalog,
                catalog_incarnation: source.catalog_incarnation,
                schema: source.schema,
                table: source.table,
                table_uuid: source.table_uuid.to_vec(),
            })
            .collect(),
    })
}

fn declaration(
    entry: meta_protocol::source::materialization::PublishedDeclaration,
) -> Result<wire::MaterializationDeclaration, ReadFailure> {
    let row = entry.definition;
    let reference = row.reference().map_err(|_| ReadFailure::Unavailable)?;
    let active = match (row.active, entry.commit) {
        (None, None) => None,
        (Some(active), Some(commit)) => Some(wire::MaterializationGeneration {
            generation_id: active.id.to_vec(),
            revision: active.revision,
            published_at: Some(wire_time(active.published_at)),
            physical_table_uuid: commit.table_uuid.to_vec(),
            commit_fingerprint: commit.fingerprint.to_vec(),
            metadata_location_sha256: commit.metadata_location_sha256.to_vec(),
            source_head_revisions: commit.source_heads,
        }),
        _ => return Err(ReadFailure::Unavailable),
    };
    let identity = row.identity;
    Ok(wire::MaterializationDeclaration {
        catalog: identity.name.catalog,
        catalog_incarnation: identity.catalog_incarnation,
        catalog_revision: identity.catalog_revision,
        schema: identity.name.schema,
        name: identity.name.table,
        incarnation: identity.incarnation.to_vec(),
        epoch: Some(row.epoch),
        suspended: Some(row.suspended),
        target_lag_override_ms: row.target_lag_override_ms,
        created_at: Some(wire_time(row.created)),
        updated_at: Some(wire_time(row.updated)),
        active,
        canonical_definition_ref: reference,
        dynamic_table: Some(identity.dynamic_table),
        sources: identity
            .sources
            .into_iter()
            .map(|source| wire::MaterializationSourceTable {
                catalog: source.catalog,
                catalog_incarnation: source.catalog_incarnation,
                schema: source.schema,
                table: source.table,
                table_uuid: source.table_uuid.to_vec(),
            })
            .collect(),
    })
}

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadMaterializationPublicationsRequest,
) -> Result<Response<wire::ReadMaterializationPublicationsResponse>, Status> {
    let target = route(required(request.route, "exact source route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "exact publication deadline",
    )?)?;
    if let Some(selector) = request.schedule_selector {
        if !request.tenant.is_empty() || !request.principal.is_empty()
            || request.expected_authorization_revision != 0 || request.minimum_publication_revision != 0
            || request.history.is_some() || !request.reader_intent.is_empty()
            || target.scope_id != meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
        {
            return Err(invalid("private materialization schedule selector"));
        }
        return read_schedule(service, certificate, target, absolute, selector).await;
    }
    let reader = if request.reader_intent.is_empty() {
        None
    } else {
        Some(meta_protocol::source::materialization::ReaderIntent::decode(&request.reader_intent)
            .map_err(|_| invalid("exact materialization reader intent"))?)
    };
    let query = PublicationQuery {
        reader,
        history: request
            .history
            .as_ref()
            .map(|value| selection(value, &request.tenant))
            .transpose()?,
        tenant: request.tenant,
        principal: request.principal,
        authorization_revision: request.expected_authorization_revision,
        minimum_publication_revision: request.minimum_publication_revision,
    };
    query
        .validate()
        .map_err(|_| invalid("bounded publication directory"))?;
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service
            .root
            .read_materialization_publications(
                target,
                query.clone(),
                certificate,
                deadline,
                service.clock.clone(),
            )
            .await?;
        if let Some((revision, row)) = &read.value.reader {
            let response = wire::ReadMaterializationPublicationsResponse {
                result: Some(Reply::Reader(wire::MaterializationReaderObservation {
                    route: Some(wire_route(read.route)),
                    applied: Some(wire_log(read.applied)),
                    observed_at: Some(wire_time(read.observed)),
                    observation_expires_at: Some(wire_time(read.expires_at)),
                    canonical_reader_observation: row.wire_bytes().map_err(|_| ReadFailure::Unavailable)?,
                    pin_revision: *revision,
                    physical_root: read.value.reader_location.as_ref().map(|(root, _)| root.clone()),
                    metadata_uri: read.value.reader_location.as_ref().map(|(_, uri)| uri.clone()),
                })),
            };
            if prost::Message::encoded_len(&response) > SEMANTIC_RESPONSE_BYTES {
                return Err(ReadFailure::Unavailable);
            }
            return Ok(response);
        }
        let response = wire::ReadMaterializationPublicationsResponse {
            result: Some(Reply::Observation(wire::MaterializationDirectory {
                route: Some(wire_route(read.route)),
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                tenant: query.tenant,
                principal: query.principal,
                authorization_revision: query.authorization_revision,
                publication_revision: read.value.revision,
                history: if let Some(selection) = request.history {
                    Some(wire::MaterializationHistoryPage {
                        selection: Some(selection),
                        gc_entries: read
                            .value
                            .gc
                            .into_iter()
                            .map(gc_event)
                            .collect::<Result<_, _>>()?,
                        refreshes: read
                            .value
                            .refreshes
                            .into_iter()
                            .map(attempt)
                            .collect::<Result<_, _>>()?,
                    })
                } else {
                    None
                },
                declarations: read
                    .value
                    .declarations
                    .into_iter()
                    .map(declaration)
                    .collect::<Result<_, _>>()?,
                rows: read
                    .value
                    .rows
                    .into_iter()
                    .map(project)
                    .collect::<Result<_, _>>()?,
            })),
        };
        if prost::Message::encoded_len(&response) > SEMANTIC_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }
    .await
    .unwrap_or_else(|error| wire::ReadMaterializationPublicationsResponse {
        result: Some(Reply::Unavailable(failure(error))),
    });
    Ok(Response::new(response))
}

async fn read_schedule(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    target: meta_protocol::command::MetaScopeRoute,
    absolute: meta_protocol::command::InstantValue,
    selector: wire::MaterializationScheduleSelector,
) -> Result<Response<wire::ReadMaterializationPublicationsResponse>, Status> {
    use meta_protocol::source::materialization::MaterializationScheduleQuery;
    let query = MaterializationScheduleQuery {
        holder: crate::registry::fence(required(selector.holder, "schedule holder")?)?,
        epoch: required(selector.epoch, "maintenance epoch")?,
        after: selector.after,
        limit: required(selector.limit, "schedule limit")?,
    };
    query.validate().map_err(|_| invalid("materialization schedule interval"))?;
    let response = async {
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let read = service.root.read_materialization_schedule_page(
            target, query.clone(), certificate, deadline, service.clock.clone(),
        ).await?;
        let response = wire::ReadMaterializationPublicationsResponse {
            result: Some(Reply::SchedulePage(wire::MaterializationSchedulePage {
                route: Some(wire_route(read.route)),
                applied: Some(wire_log(read.applied)),
                observed_at: Some(wire_time(read.observed)),
                observation_expires_at: Some(wire_time(read.expires_at)),
                holder: Some(crate::registry::wire_coordinator_fence(query.holder)),
                epoch: Some(query.epoch),
                after: query.after,
                last_visited: read.value.last_visited,
                complete: read.value.complete,
                authorization_revision: read.value.authorization_revision,
                rows: read.value.rows.into_iter().map(|row| wire::MaterializationDueSchedule {
                    tenant: row.owner.tenant, principal: row.owner.principal,
                    catalog: row.name.catalog, schema: row.name.schema, name: row.name.table,
                    catalog_incarnation: row.catalog_incarnation, catalog_revision: row.catalog_revision,
                    dynamic_table: row.dynamic_table, target_lag_ms: row.target_lag_ms,
                    original: Some(wire::ScheduledMaterializationSelection {
                        incarnation: row.run.incarnation.to_vec(),
                        occurrence: Some(wire_time(row.run.occurrence)),
                        occurrence_sha256: row.run.occurrence_sha256.to_vec(),
                        definition_revision: row.run.definition_revision,
                        object_epoch: row.run.object_epoch,
                        generation: row.run.generation.to_vec(),
                        schedule_version: row.run.schedule_version,
                        authorization_revision: row.run.authorization_revision,
                    }),
                }).collect(),
            })),
        };
        if prost::Message::encoded_len(&response) > SEMANTIC_RESPONSE_BYTES {
            return Err(ReadFailure::Unavailable);
        }
        read.publication.check(service.clock.as_ref())?;
        Ok(response)
    }.await.unwrap_or_else(|e| wire::ReadMaterializationPublicationsResponse {
        result: Some(Reply::Unavailable(failure(e))),
    });
    Ok(Response::new(response))
}
