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
        Kind::Dependencies=>HistoryKind::Dependencies,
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
fn refresh_kind(kind: history::RefreshKind) -> Result<&'static str, ReadFailure> {
    match kind {
        history::RefreshKind::Full => Ok("FULL"),
        history::RefreshKind::AppendOnly => Ok("INCREMENTAL_APPEND_ONLY"),
        history::RefreshKind::PartitionReplace => Ok("INCREMENTAL_PARTITION_REPLACE"),
        history::RefreshKind::AffectedKey => Ok("INCREMENTAL_AFFECTED_KEY"),
        history::RefreshKind::Cdc => Ok("INCREMENTAL_CDC"),
    }
}
fn attempt(row: history::RefreshHistory) -> Result<wire::MaterializationRefreshEvent, ReadFailure> {
    let kind=refresh_kind(row.kind)?;
    let trigger=match row.trigger {
        history::Trigger::Manual=>"MANUAL",history::Trigger::Scheduled=>"SCHEDULED",
        history::Trigger::Creation=>"CREATION",_=>return Err(ReadFailure::Unavailable),
    };
    let state=match row.state {
        history::AttemptState::Building=>"BUILDING",history::AttemptState::Published=>"PUBLISHED",
        _=>return Err(ReadFailure::Unavailable),
    };
    Ok(wire::MaterializationRefreshEvent {
        incarnation: row.object.incarnation.to_vec(),
        attempt_id: row.attempt_id.to_vec(),
        definition_revision: row.definition_revision,
        refresh_kind:kind.into(),
        trigger: trigger.into(),
        state: state.into(),
        error_code: row.error_code,
        requesting: row.requesting,
        definer: row.definer,
        created_at: Some(wire_time(row.time.created)),
        updated_at: Some(wire_time(row.time.updated)),
    })
}

fn schedule_status(s:meta_protocol::source::materialization::ScheduleRecord)->wire::MaterializationScheduleStatus{
    use meta_protocol::source::materialization::SchedulePhase;
    let phase=match s.phase {
        SchedulePhase::Disabled=>"DISABLED",SchedulePhase::AwaitingPublication=>"AWAITING_PUBLICATION",
        SchedulePhase::Active=>"ACTIVE",SchedulePhase::Suspended=>"SUSPENDED",
        SchedulePhase::PolicySuspended=>"POLICY_SUSPENDED",SchedulePhase::Retired=>"RETIRED",
    };
    wire::MaterializationScheduleStatus {
        object_epoch:s.object_epoch,schedule_version:s.version,target_lag_ms:s.target_lag_ms,phase:phase.into(),
        consecutive_failures:s.consecutive_failures,last_success:s.last_success.map(wire_time),
        next_due:s.next_due.map(wire_time),lease_execution_id:s.lease.map(|v|v.execution_id),
        last_terminal_execution_id:s.last_terminal.map(|v|v.execution_id),
    }
}

fn gc_event(row: history::GcHistory) -> Result<wire::MaterializationGcEvent, ReadFailure> {
    let (decision,state) = match (row.decision,row.state) {
        (history::GcDecision::Defer,history::GcState::Pending)=>("DEFER","PENDING"),
        (history::GcDecision::Collect,history::GcState::Pending)=>("COLLECT","PENDING"),
        (history::GcDecision::Collect,history::GcState::Applied)=>("COLLECT","APPLIED"),
        _=>return Err(ReadFailure::Unavailable),
    };
    Ok(wire::MaterializationGcEvent {
        incarnation: row.object.incarnation.to_vec(),
        entry_id: row.entry_id.to_vec(),
        generation_id: row.generation_id.to_vec(),
        decision: decision.into(),
        state: state.into(),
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
                table_uuid: source.table_uuid.to_vec(),logical_incarnation:None,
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
            refresh_kind:refresh_kind(commit.refresh_kind)?.into(),
            definition_cut_revision:commit.definition_cut_revision,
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
        schedule:Some(schedule_status(*entry.schedule)),
        created_at: Some(wire_time(row.created)),
        updated_at: Some(wire_time(row.updated)),
        active,
        canonical_definition_ref: reference,
        dynamic_table: Some(identity.dynamic_table),
        sources: identity.sources.into_iter().map(|source|{
            use meta_protocol::source::materialization::MaterializationSource;
            match source {
                MaterializationSource::Iceberg(source)=>wire::MaterializationSourceTable {catalog:source.catalog,catalog_incarnation:source.catalog_incarnation,
                    schema:source.schema,table:source.table,table_uuid:source.table_uuid.to_vec(),logical_incarnation:None},
                MaterializationSource::Logical(source)=>wire::MaterializationSourceTable {catalog:source.name.catalog,catalog_incarnation:source.catalog_incarnation,
                    schema:source.name.schema,table:source.name.table,table_uuid:Vec::new(),logical_incarnation:Some(source.incarnation.to_vec())},
            }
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
    if let Some(selector)=request.pin_state_selector {
        use meta_protocol::source::materialization::{ReaderIntent,ReaderPinStateQuery};
        if request.history.is_some()||request.schedule_selector.is_some()||request.physical_selector.is_some()
            ||request.retained_selector.is_some()||!request.reader_intent.is_empty()||!request.interval_intent.is_empty(){
            return Err(invalid("ambiguous materialization pin state"))
        }
        let original=match (selector.original_reader_intent,selector.pin_revision){
            (None,None)=>None,
            (Some(raw),Some(revision))=>Some((ReaderIntent::decode(&raw).map_err(|_|invalid("original materialization pin intent"))?,revision)),
            _=>return Err(invalid("incomplete original materialization pin selector")),
        };
        let q=ReaderPinStateQuery{tenant:request.tenant.clone(),principal:request.principal,
            authorization_revision:request.expected_authorization_revision,minimum_publication_revision:request.minimum_publication_revision,
            execution:selector.execution_id,name:meta_protocol::source::acl::TableIdentity{tenant:request.tenant,catalog:selector.catalog,
                schema:selector.schema,table:selector.table},generation:selector.exact_generation_id.try_into().map_err(|_|invalid("exact pin generation"))?,original};
        q.validate().map_err(|_|invalid("bounded original pin observation"))?;
        let response=async{
            let deadline=ReadDeadline::for_request(service.clock.as_ref(),absolute)?;
            let v=service.root.read_materialization_pin_state(target,q,certificate,deadline,service.clock.clone()).await?;
            let mut original=Vec::new();
            v.value.intent.append(&mut original).map_err(|_|ReadFailure::Unavailable)?;
            let terminal=v.value.terminal;
            let result=wire::ReadMaterializationPublicationsResponse{result:Some(Reply::PinState(wire::MaterializationPinStateObservation{
                route:Some(wire_route(v.route)),applied:Some(wire_log(v.applied)),observed_at:Some(wire_time(v.observed)),
                observation_expires_at:Some(wire_time(v.expires_at)),execution_id:v.value.intent.owner.execution_id,
                generation_id:v.value.generation.to_vec(),owner_principal:v.value.intent.subject.principal,
                canonical_reader_intent:original,pin_revision:v.value.pin_revision,
                phase:(if terminal.is_some(){"RELEASED"}else{"HELD"}).into(),terminal_event:terminal.map(|(event,_)|event.to_vec()),
                terminal_revision:terminal.map(|(_,revision)|revision),
            }))};
            if prost::Message::encoded_len(&result)>SEMANTIC_RESPONSE_BYTES{return Err(ReadFailure::Unavailable)}
            v.publication.check(service.clock.as_ref())?;Ok(result)
        }.await.unwrap_or_else(|e|wire::ReadMaterializationPublicationsResponse{result:Some(Reply::Unavailable(failure(e)))});
        return Ok(Response::new(response));
    }
    if let Some(selector) = request.schedule_selector {
        if !request.tenant.is_empty() || !request.principal.is_empty()
            || request.expected_authorization_revision != 0 || request.minimum_publication_revision != 0
            || request.history.is_some() || request.physical_selector.is_some() || request.retained_selector.is_some() || !request.reader_intent.is_empty()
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
    let physical_selector=request.physical_selector.clone();
    let physical=physical_selector.as_ref().map(|value| {
        Ok::<_,Status>(meta_protocol::source::materialization::PhysicalQuery {
            name:meta_protocol::source::acl::TableIdentity{tenant:request.tenant.clone(),catalog:value.catalog.clone(),
                schema:value.schema.clone(),table:value.name.clone()},
            generation:value.expected_generation_id.as_slice().try_into().map_err(|_|invalid("exact materialization generation"))?,
        })
    }).transpose()?;
    let retained_selector=request.retained_selector.clone();
    let retained=retained_selector.as_ref().map(|value| {
        Ok::<_,Status>(meta_protocol::source::materialization::PhysicalQuery {
            name:meta_protocol::source::acl::TableIdentity{tenant:request.tenant.clone(),catalog:value.catalog.clone(),
                schema:value.schema.clone(),table:value.name.clone()},
            generation:value.expected_generation_id.as_slice().try_into().map_err(|_|invalid("exact retained materialization generation"))?,
        })
    }).transpose()?;
    let interval=if request.interval_intent.is_empty(){None}else{
        Some(meta_protocol::source::materialization::IntervalPreparationIntent::decode(&request.interval_intent)
            .map_err(|_|invalid("exact interval preparation request"))?)
    };
    let query = PublicationQuery {
        physical,retained,
        reader,interval,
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
        if let Some(value)=read.value.interval{
            use meta_protocol::source::materialization::OriginalSourceProof;
            let preparation=value.preparation;
            let sources=value.sources.into_iter().map(|source|{
                let use_sha256=source.original_digest().map_err(|_|ReadFailure::Unavailable)?.to_vec();
                let metadata=source.metadata_reference().map_err(|_|ReadFailure::Unavailable)?;
                let Some(snapshot)=source.snapshot else{return Err(ReadFailure::Unavailable)};
                let OriginalSourceProof::Native{membership_sha256,canonical}=source.proof else{return Err(ReadFailure::Unavailable)};
                Ok(wire::MaterializationIntervalSource{role:source.role as u32,catalog:source.source.catalog,schema:source.source.schema,
                    name:source.source.table,table_uuid:source.source.table_uuid.to_vec(),head_revision:source.head_revision,
                    snapshot_id:snapshot,native_head_sha256:source.head_sha256.to_vec(),original_metadata_ref:metadata,
                    root:source.root,metadata_uri:source.metadata_uri,native_membership_sha256:membership_sha256.to_vec(),
                    native_membership_canonical:canonical,retained_use_sha256:use_sha256})
            }).collect::<Result<Vec<_>,ReadFailure>>()?;
            let response=wire::ReadMaterializationPublicationsResponse{result:Some(Reply::Interval(wire::MaterializationIntervalObservation{
                route:Some(wire_route(read.route)),applied:Some(wire_log(read.applied)),observed_at:Some(wire_time(read.observed)),
                observation_expires_at:Some(wire_time(read.expires_at)),original_intent:preparation.original.body().map_err(|_|ReadFailure::Unavailable)?,
                held_revision:preparation.held_at.index,roster_sha256:preparation.roster_sha256.to_vec(),
                sources,before_retained_use_sha256:preparation.original.before_retained_use_sha256.to_vec(),
            }))};
            if prost::Message::encoded_len(&response)>SEMANTIC_RESPONSE_BYTES{return Err(ReadFailure::Unavailable)}
            read.publication.check(service.clock.as_ref())?;
            return Ok(response)
        }
        if let Some(value)=read.value.retained {
            let sources=value.sources.into_iter().map(|source| {
                let retained_use_sha256=source.original_digest().map_err(|_|ReadFailure::Unavailable)?.to_vec();
                let original_metadata_ref=source.metadata_reference().map_err(|_|ReadFailure::Unavailable)?;
                let original_proof_sha256=source.proof_digest().to_vec();
                let (terminal_event_id,terminal_revision,released_at)=match source.released {
                    Some(terminal)=>(Some(terminal.terminal_event.to_vec()),Some(terminal.terminal_revision),Some(wire_time(terminal.settled_at))),
                    None=>(None,None,None),
                };
                Ok::<_,ReadFailure>(wire::MaterializationRetainedSource {
                    role:source.role as u32,source_catalog:source.source.catalog,source_schema:source.source.schema,
                    source_table:source.source.table,source_table_uuid:source.source.table_uuid.to_vec(),head_revision:source.head_revision,
                    snapshot_id:source.snapshot,source_head_sha256:source.head_sha256.to_vec(),retained_use_sha256,
                    held_revision:source.held_at.index,terminal_event_id,terminal_revision,released_at,original_metadata_ref,
                    source_root:source.root,original_metadata_uri:source.metadata_uri,original_proof_sha256,
                })
            }).collect::<Result<Vec<_>,_>>()?;
            let response=wire::ReadMaterializationPublicationsResponse{result:Some(Reply::Retained(wire::MaterializationRetainedObservation {
                route:Some(wire_route(read.route)),applied:Some(wire_log(read.applied)),observed_at:Some(wire_time(read.observed)),
                observation_expires_at:Some(wire_time(read.expires_at)),selection:retained_selector,tenant:query.tenant,principal:query.principal,
                authorization_revision:query.authorization_revision,publication_revision:read.value.revision,generation_id:value.generation.to_vec(),
                materialization_incarnation:value.incarnation.to_vec(),original_attempt_id:value.attempt.attempt_id.to_vec(),sources,
                attempt:Some(attempt(value.attempt)?),base_generation_id:value.base_generation.map(|id|id.to_vec()),
            }))};
            if prost::Message::encoded_len(&response)>SEMANTIC_RESPONSE_BYTES{return Err(ReadFailure::Unavailable);}
            read.publication.check(service.clock.as_ref())?;
            return Ok(response);
        }
        if let Some(value)=read.value.physical {
            let response=wire::ReadMaterializationPublicationsResponse{
                result:Some(Reply::Physical(wire::MaterializationPhysicalObservation{
                    route:Some(wire_route(read.route)),applied:Some(wire_log(read.applied)),
                    observed_at:Some(wire_time(read.observed)),observation_expires_at:Some(wire_time(read.expires_at)),
                    selection:physical_selector,tenant:query.tenant,principal:query.principal,
                    authorization_revision:query.authorization_revision,publication_revision:read.value.revision,
                    canonical_generation:value.generation.wire_bytes().map_err(|_|ReadFailure::Unavailable)?,
                    canonical_membership:value.canonical_membership,physical_root:value.physical_root,metadata_uri:value.metadata_uri,
                    attempt:Some(attempt(value.attempt)?),
                    base_generation_id:value.base_generation.map(|id|id.to_vec()),
                    membership_sha256:value.membership_sha256.to_vec(),
                    schedule:Some(schedule_status(*value.schedule)),
                })),
            };
            if prost::Message::encoded_len(&response)>SEMANTIC_RESPONSE_BYTES{return Err(ReadFailure::Unavailable);}
            read.publication.check(service.clock.as_ref())?;
            return Ok(response);
        }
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
                        dependencies:read.value.dependencies.into_iter().map(|edge|wire::MaterializationDependencyEvent {
                            downstream_incarnation:edge.downstream.incarnation.to_vec(),downstream_definition_revision:edge.downstream_definition_revision,
                            downstream_catalog:edge.downstream.name.catalog,downstream_schema:edge.downstream.name.schema,downstream_name:edge.downstream.name.table,
                            upstream_incarnation:edge.upstream.incarnation.to_vec(),upstream_catalog:edge.upstream.name.catalog,
                            upstream_schema:edge.upstream.name.schema,upstream_name:edge.upstream.name.table,
                            kind:match edge.kind{history::DependencyKind::Direct=>"DIRECT",history::DependencyKind::Indirect=>"INDIRECT"}.into(),
                            downstream_catalog_incarnation:edge.downstream.catalog_incarnation,upstream_catalog_incarnation:edge.upstream.catalog_incarnation,
                        }).collect(),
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
        collect_garbage: selector.collect_garbage,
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
                gc_rows: read.value.gc_rows,
                collect_garbage: query.collect_garbage,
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

#[cfg(test)]
mod tests {
    use super::*;
    use meta_protocol::{
        command::InstantValue,
        source::{
            acl::TableIdentity,
            materialization::history::{
                AttemptState, HistoryObject, HistoryTime, RefreshHistory, RefreshKind, Trigger,
            },
        },
    };

    fn row(kind: RefreshKind) -> RefreshHistory {
        let at = InstantValue { epoch_second: 10, nano: 0 };
        RefreshHistory {
            attempt_id: [1; 16],
            object: HistoryObject {
                name: TableIdentity {
                    tenant: "tenant".into(),
                    catalog: "lake".into(),
                    schema: "sales".into(),
                    table: "totals".into(),
                },
                catalog_incarnation: "lake-1".into(),
                incarnation: [2; 16],
            },
            definition_revision: 3,
            kind,
            trigger: Trigger::Manual,
            state: AttemptState::Published,
            error_code: None,
            requesting: "alice".into(),
            definer: "alice".into(),
            time: HistoryTime { created: at, updated: at },
        }
    }

    #[test]
    fn refresh_history_preserves_each_exact_kind_name() {
        for (kind, expected) in [
            (RefreshKind::Full, "FULL"),
            (RefreshKind::AppendOnly, "INCREMENTAL_APPEND_ONLY"),
            (RefreshKind::PartitionReplace, "INCREMENTAL_PARTITION_REPLACE"),
            (RefreshKind::AffectedKey, "INCREMENTAL_AFFECTED_KEY"),
            (RefreshKind::Cdc, "INCREMENTAL_CDC"),
        ] {
            assert_eq!(refresh_kind(kind).unwrap(), expected);
            assert_eq!(attempt(row(kind)).unwrap().refresh_kind, expected);
        }
    }

    #[test]
    fn non_published_or_incomplete_history_cannot_be_reported() {
        let mut failed = row(RefreshKind::Cdc);
        failed.state = AttemptState::Failed;
        failed.error_code = Some("FAILED_REFRESH".into());
        assert!(matches!(attempt(failed).unwrap_err(), ReadFailure::Unavailable));
    }
}
