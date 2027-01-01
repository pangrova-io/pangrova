//! Original actor, frozen admission and SQL session observations.
use super::SourceAuthorityService;
use super::codec::{decode, digest, failure, wire_properties};
use crate::codec::{invalid, required, route, time, wire_route, wire_time};
use meta_protocol::rpc as wire;
use meta_protocol::source::query::QueryOrigin;
use meta_protocol::source::session::SqlProperty;
use meta_raft::replica::ReadDeadline;
use meta_raft::replica::ReadFailure;
use tonic::{Response, Status};

pub(super) async fn read_admission(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadSourceQueryAdmissionRequest,
) -> Result<Response<wire::ReadSourceQueryAdmissionResponse>, Status> {
    use wire::read_source_query_admission_response::Result as R;

    let w = request;
    let absolute = time(required(
        w.status_deadline,
        "independent query status deadline",
    )?)?;
    let original = decode(required(w.original, "exact original FreezeQuery")?)?;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let (v, publication) = service
            .root
            .read_source_query_admission(original, certificate, d, service.clock.clone())
            .await?;
        let a = v.value;
        let admission_sha256 = a
            .commitment()
            .map_err(|_| ReadFailure::Unavailable)?
            .to_vec();
        let (
            origin,
            session_id,
            session_revision,
            maintenance_epoch,
            holder_generation,
            holder_token,
        ) = match a.origin {
            QueryOrigin::Session { id, revision } => (
                wire::SourceQueryOrigin::Session,
                id.to_vec(),
                Some(revision),
                None,
                None,
                None,
            ),
            QueryOrigin::Ordinary => (
                wire::SourceQueryOrigin::Ordinary,
                Vec::new(),
                None,
                None,
                None,
                None,
            ),
            QueryOrigin::ScheduledMaterialization(run) => (
                wire::SourceQueryOrigin::ScheduledMaterialization,
                Vec::new(),
                None,
                Some(run.epoch),
                Some(run.holder_generation),
                Some(run.holder_token),
            ),
            QueryOrigin::ScheduledCdc(run) => (
                wire::SourceQueryOrigin::ScheduledCdc,
                Vec::new(),
                None,
                Some(run.term),
                Some(run.holder_generation),
                Some(run.holder_token),
            ),
            QueryOrigin::ScheduledRun(run) => (
                wire::SourceQueryOrigin::ScheduledRun,
                Vec::new(),
                None,
                Some(run.epoch),
                Some(run.holder_generation),
                Some(run.holder_token),
            ),
            QueryOrigin::ScheduledQuality {
                epoch,
                holder_generation,
                holder_token,
            } => (
                wire::SourceQueryOrigin::ScheduledQuality,
                Vec::new(),
                None,
                Some(epoch),
                Some(holder_generation),
                Some(holder_token),
            ),
        };
        let result = R::Observation(wire::SourceQueryAdmissionObservation {
            origin: origin as i32,
            scheduled_materialization: match a.origin {
                QueryOrigin::ScheduledMaterialization(run) => {
                    Some(wire::ScheduledMaterializationSelection {
                        incarnation: run.incarnation.to_vec(),
                        occurrence: Some(wire_time(run.occurrence)),
                        occurrence_sha256: run.occurrence_sha256.to_vec(),
                        definition_revision: run.definition_revision,
                        object_epoch: run.object_epoch,
                        generation: run.generation.to_vec(),
                        schedule_version: run.schedule_version,
                        authorization_revision: run.authorization_revision,
                    })
                }
                _ => None,
            },
            scheduled_cdc: match a.origin {
                QueryOrigin::ScheduledCdc(r) => Some(wire::ScheduledCdcSelection {
                    checkpoint: r.checkpoint.to_vec(),
                    stream_epoch: r.stream_epoch,
                    definition_sha256: r.definition.to_vec(),
                    authorization_revision: r.authorization_revision,
                    topic_sha256: r.topic.to_vec(),
                    partition: Some(r.partition),
                    start_offset: Some(r.start),
                    end_offset: r.end,
                }),
                _ => None,
            },
            scheduled_run: match a.origin {
                QueryOrigin::ScheduledRun(r) => Some(wire::ScheduledRunSelection {
                    rule_id: r.rule_id,
                    rule_revision: r.rule_revision,
                    authorization_revision: r.authorization_revision,
                    scheduled_epoch_second: r.scheduled_epoch_second,
                }),
                _ => None,
            },
            maintenance_epoch,
            holder_generation,
            holder_token,
            route: Some(wire_route(v.route)),
            applied: Some(crate::codec::wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            cell_revision: Some(v.revision),
            tenant: a.owner.tenant,
            principal: a.owner.principal,
            query_operation_id: a.query_operation_id,
            session_id,
            session_revision,
            admitted_at: Some(wire_time(a.admitted_at)),
            expires_at: Some(wire_time(a.expires_at)),
            raw_request_fingerprint: a.raw_request_fingerprint.to_vec(),
            scoped_request_fingerprint: a.scoped_request_fingerprint.to_vec(),
            effective_properties_sha256: a.effective_properties_sha256.to_vec(),
            admission_sha256,
        });
        publication.check(service.clock.as_ref())?;
        Ok(result)
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadSourceQueryAdmissionResponse {
        result: Some(result),
    }))
}

pub(super) async fn read_actor(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadCurrentSourceActorRequest,
) -> Result<Response<wire::ReadCurrentSourceActorResponse>, Status> {
    use meta_protocol::root::directory::RootActorRole;
    use wire::read_current_source_actor_response::Result as R;

    let w = request;
    let absolute = time(required(
        w.absolute_deadline,
        "current source actor deadline",
    )?)?;
    let target = route(required(w.route, "exact source route")?)?;
    let role = match w.expected_role {
        4 => RootActorRole::AuthenticationIssuer,
        7 => RootActorRole::CatalogConfigProvider,
        9 => RootActorRole::SemanticDefinitionProvider,
        10 => RootActorRole::QualityResultProvider,
        _ => return Err(invalid("exact source self role")),
    };
    let role_wire = w.expected_role;
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_current_source_actor(target, role, certificate, d, service.clock.clone())
            .await?;
        let result = R::Observation(wire::CurrentSourceActorObservation {
            route: Some(wire_route(v.route)),
            root_route: Some(wire_route(v.actor.root_route)),
            registry_route: Some(wire_route(v.actor.registry_route)),
            applied: Some(crate::codec::wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            expires_at: Some(wire_time(v.expires_at)),
            role: role_wire,
            certificate_sha256: v.actor.certificate_sha256.to_vec(),
            enrollment_revision: Some(v.actor.enrollment_revision),
            enrollment_sha256: v.actor.enrollment_sha256.to_vec(),
            permanent_process_sha256: v.actor.permanent_process_sha256.to_vec(),
        });
        meta_raft::replica::check_publication(d, service.clock.as_ref(), v.observed, v.expires_at)?;
        Ok(result)
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadCurrentSourceActorResponse {
        result: Some(result),
    }))
}

pub(super) async fn read_sql_session(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadSourceSqlSessionRequest,
) -> Result<Response<wire::ReadSourceSqlSessionResponse>, Status> {
    use meta_protocol::source::session::{
        SqlOwner, SqlProperties, SqlSessionOpenReadIntent, SqlSessionReadIntent,
        SqlSessionReadPurpose,
    };
    use meta_raft::replica::{OriginalSqlSessionRead, SelectedSqlSessionObservation};
    use wire::{
        read_source_sql_session_request::Purpose as P,
        read_source_sql_session_response::Result as R,
        source_sql_session_observation::Purpose as O,
    };
    let w = request;
    let absolute = time(required(
        w.absolute_deadline,
        "source SQL session deadline",
    )?)?;
    let target = route(required(w.route, "exact source route")?)?;
    let owner = SqlOwner {
        tenant: w.tenant,
        principal: w.principal,
    };
    let known = |purpose| {
        let request = SqlSessionReadIntent {
            owner: owner.clone(),
            session_id: w
                .session_id
                .as_slice()
                .try_into()
                .map_err(|_| invalid("exact original session UUID"))?,
            purpose,
        };
        request
            .validate()
            .map_err(|_| invalid("exact original SQL session read identity"))?;
        Ok::<_, Status>(OriginalSqlSessionRead::Known(request))
    };
    let (intent, echo) = match required(w.purpose, "exact source SQL session read purpose")? {
        P::ActiveHead(v) => (known(SqlSessionReadPurpose::ActiveHead)?, O::ActiveHead(v)),
        P::ClosedHead(v) => (known(SqlSessionReadPurpose::ClosedHead)?, O::ClosedHead(v)),
        P::AssignmentReceipt(v) => (
            known(SqlSessionReadPurpose::AssignmentReceipt {
                operation_id: v.original_operation_id.clone(),
            })?,
            O::AssignmentReceipt(v),
        ),
        P::OpenReceipt(v) => {
            use wire::source_sql_property::Value;
            if !w.session_id.is_empty() {
                return Err(invalid("OPEN receipt has no caller-issued session UUID"));
            }
            let entries = v
                .original_properties
                .iter()
                .map(|p| {
                    Ok(
                        match required(p.value.clone(), "exact original SQL property")? {
                            Value::Catalog(x) => SqlProperty::Catalog(x),
                            Value::Schema(x) => SqlProperty::Schema(x),
                            Value::Timezone(x) => SqlProperty::Timezone(x),
                            Value::Locale(x) => SqlProperty::Locale(x),
                        },
                    )
                })
                .collect::<Result<Vec<_>, Status>>()?;
            let i = SqlSessionOpenReadIntent {
                owner,
                key_sha256: digest(v.original_key_sha256.clone())?,
                lifetime_ms: required(v.original_lifetime_ms, "original lifetime")?,
                properties: SqlProperties(entries),
            };
            i.validate()
                .map_err(|_| invalid("exact original SQL OPEN receipt identity"))?;
            (OriginalSqlSessionRead::Open(i), O::OpenReceipt(v))
        }
    };
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        match service
            .root
            .read_source_sql_session(target, intent, None, certificate, d, service.clock.clone())
            .await?
        {
            SelectedSqlSessionObservation::Rejected {
                reason,
                publication,
            } => {
                let result = R::Rejected(wire::SourceSqlSessionRejected {
                    reason: reason as i32,
                });
                publication.check(service.clock.as_ref())?;
                Ok(result)
            }
            SelectedSqlSessionObservation::Observed {
                selected: v,
                expires_at,
                publication,
            } => {
                let a = v.value;
                let result = R::Observation(wire::SourceSqlSessionObservation {
                    route: Some(wire_route(v.route)),
                    applied: Some(crate::codec::wire_log(v.applied)),
                    observed_at: Some(wire_time(v.observed)),
                    observation_expires_at: Some(wire_time(expires_at)),
                    tenant: a.owner.tenant,
                    principal: a.owner.principal,
                    session_id: a.session_id.to_vec(),
                    revision: Some(a.revision),
                    properties: wire_properties(a.properties),
                    assigned_property: a.assigned_property.map(super::codec::wire_property),
                    expires_at: Some(wire_time(a.expires_at)),
                    row_revision: Some(a.row_revision),
                    purpose: Some(echo),
                });
                publication.check(service.clock.as_ref())?;
                Ok(result)
            }
        }
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadSourceSqlSessionResponse {
        result: Some(result),
    }))
}
