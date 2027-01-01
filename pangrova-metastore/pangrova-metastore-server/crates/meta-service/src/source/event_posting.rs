// SPDX-License-Identifier: Apache-2.0
//! A publisher can observe a selected base without learning any execution.
//! The original journal owner may additionally read its own drained roster.
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::{
    rpc as wire,
    source::{acl::TableIdentity, event::{posting::{Publication,Query}, slot::{Phase,Slot}}},
};
use meta_raft::replica::{ReadDeadline,ReadFailure};
use tonic::{Response,Status};

fn object(v: meta_protocol::object::ImmutableObjectRef) -> wire::LanceClosedDataFile {
    wire::LanceClosedDataFile {
        object_key: v.object_key,
        version_id: v.version_id,
        size_bytes: v.size_bytes as u64,
        sha256: v.content_sha256.to_vec(),
    }
}

fn stage(v: Slot) -> Result<wire::RealtimePublicationStage,ReadFailure> {
    let template_sha256 = v.issue.template().map_err(|_|ReadFailure::Unavailable)?.to_vec();
    let pending_request_sha256 = match &v.phase {
        Phase::Publishing(_,permit) => permit.issuer.request.to_vec(),
        _ => Vec::new(),
    };
    let (version_id,terminal) = match v.phase {
        Phase::Verified(version) | Phase::Publishing(version,_) => (version.version_id,None),
        Phase::Published(version,receipt) => {
            let issuer = receipt.permit.issuer;
            (version.version_id,Some(wire::realtime_publication_stage::Terminal {
                stage_sha256: receipt.permit.stage.to_vec(),
                worker_id: issuer.worker.worker_id,
                domain: issuer.worker.admission_domain_id,
                incarnation: issuer.worker.incarnation_id,
                request_sha256: issuer.request.to_vec(),
                version: receipt.version,
                epoch: receipt.epoch,
                inserted: receipt.inserted,
            }))
        },
        _ => return Err(ReadFailure::Unavailable),
    };
    Ok(wire::RealtimePublicationStage {template_sha256,version_id,terminal,pending_request_sha256})
}

fn digest(raw: &[u8]) -> Result<[u8;32],Status> {
    let hash = raw.try_into().map_err(|_|invalid("event digest"))?;
    if hash == [0;32] {return Err(invalid("empty event digest"))}
    Ok(hash)
}

fn name(value: &str) -> Result<String,Status> {
    if value.is_empty() || value.len()>1024 || value == "*" || value.chars().any(char::is_control) {
        return Err(invalid("event identity"));
    }
    Ok(value.to_owned())
}

pub(super) async fn read(
    service:&SourceAuthorityService,
    certificate:[u8;32],
    request:wire::ReadRealtimeEventPublicationRequest,
) -> Result<Response<wire::ReadRealtimeEventPublicationResponse>,Status> {
    use wire::read_realtime_event_publication_response::Result as R;
    let target = route(required(request.route.clone(),"event publication route")?)?;
    let absolute = time(required(request.absolute_deadline,"event publication deadline")?)?;
    if target.scope_id != meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
        || request.catalog_revision==0 {
        return Err(invalid("event authority"));
    }
    let resolve = request.resolve_authorization_revision != 0;
    let step = !request.original_event_step.is_empty();
    let history = resolve && step;
    let retained = request.original_event_step.starts_with(&[0, 0, 4])
        || request.original_event_step.starts_with(&[0, 0, 7]);
    if resolve && !request.table_id.is_empty()
        || (resolve || step) && (!request.membership.is_empty()
        || !request.manifest_sha256.is_empty() || request.claim.is_some()) {
        return Err(invalid("event lookup cannot select a publication claim"));
    }
    let query = Query {
        history: if history {
            Some(Box::new(meta_protocol::source::event::posting::History::decode(&request.original_event_step)
                .map_err(|_|invalid("invalid event history purpose"))?))
        } else {None},
        resolve_revision:resolve.then_some(request.resolve_authorization_revision),
        retained: if retained {
            Some(Box::new(meta_protocol::source::event::merge::RetainedRead::decode(&request.original_event_step)
                .map_err(|_|invalid("retained event selection"))?))
        } else {None},
        original_step: if step && !history && !retained {
            Some(Box::new(meta_protocol::source::event::publication::Command::decode(
                &request.original_event_step,
            ).map_err(|_|invalid("original event step"))?))
        } else { None },
        actor:name(&request.coordinator_id)?,
        incarnation:name(&request.incarnation)?,
        principal:name(&request.principal)?,
        table:TableIdentity {tenant:name(&request.tenant)?,catalog:name(&request.catalog)?,
            schema:name(&request.schema)?,table:name(&request.table)?},
        table_id:if resolve {String::new()} else {name(&request.table_id)?},
        catalog_revision:request.catalog_revision,
        catalog_incarnation:name(&request.catalog_incarnation)?,
        membership:if resolve || step {[0;32]} else {digest(&request.membership)?},
        manifest:if resolve || step {[0;32]} else {digest(&request.manifest_sha256)?},
        commit:match &request.claim {
            Some(c)=>Some((name(&c.execution_id)?,digest(&c.commit_fingerprint)?)),
            None=>None,
        },
    };
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(),absolute)?;
        let v = service.root.read_realtime_event_publication(target,query,certificate,d,service.clock.clone()).await?;
        let (head,current_event_step) = match v.value.state {
            Publication::HistoryAllowed => {
                let observation = wire::RealtimeEventPublicationObservation {
                    selection: Some(request),
                    applied: Some(wire_log(v.applied)),
                    observed_at: Some(wire_time(v.observed)),
                    observation_expires_at: Some(wire_time(v.expires_at)),
                    ..Default::default()
                };
                v.publication.check(service.clock.as_ref())?;
                return Ok(R::Observation(observation));
            }
            Publication::Head(head) => (head,Vec::new()),
            Publication::Retained(head,frame) => (head,frame),
            Publication::Step(current) => {
                let observation = wire::RealtimeEventPublicationObservation {
                    selection: Some(request),
                    applied: Some(wire_log(v.applied)),
                    observed_at: Some(wire_time(v.observed)),
                    observation_expires_at: Some(wire_time(v.expires_at)),
                    current_event_step: current.canonical().map_err(|_|ReadFailure::Unavailable)?,
                    ..Default::default()
                };
                v.publication.check(service.clock.as_ref())?;
                return Ok(R::Observation(observation));
            }
        };
        let (seal,maximum_bytes,allocation,term) = match v.value.assignment {
            Some(plan)=>(plan.seal,plan.maximum,plan.allocation,plan.term as u64),
            None=>Default::default(),
        };
        let observation = wire::RealtimeEventPublicationObservation {
            selection:Some(request),
            applied:Some(wire_log(v.applied)),
            observed_at:Some(wire_time(v.observed)),
            observation_expires_at:Some(wire_time(v.expires_at)),
            current_event_step,
            table_uuid:head.source.table_uuid().map_err(|_|ReadFailure::Unavailable)?.to_vec(),
            table_id:head.source.table_id,
            rows:head.rows,
            membership:head.membership.to_vec(),
            generation:head.source.generation,
            uri:head.source.dataset_uri,
            scope_sha256:head.source.exact_storage_scope_sha256.to_vec(),
            schema_sha256:head.schema.to_vec(),
            manifest:Some(object(head.manifest)),
            transaction:Some(object(head.transaction)),
            merged_data:head.data.map(object),
            store:head.store_incarnation,
            seal,maximum_bytes,allocation,term,
            stages:v.value.slots.into_iter().map(stage).collect::<Result<_,_>>()?,
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(observation))
    }.await.unwrap_or_else(|e|R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadRealtimeEventPublicationResponse{result:Some(result)}))
}
