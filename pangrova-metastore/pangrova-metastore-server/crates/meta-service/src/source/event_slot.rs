// SPDX-License-Identifier: Apache-2.0
//! A slot read confirms a prior event transition. It cannot issue a PUT permit.
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::{
    rpc as wire,
    source::event::slot::{Phase, Query},
};
use meta_raft::replica::ReadDeadline;
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadRealtimeEventSlotRequest,
) -> Result<Response<wire::ReadRealtimeEventSlotResponse>, Status> {
    use wire::{
        read_realtime_event_slot_response::Result as R, realtime_event_slot_observation::Phase as P,
    };
    let target = route(required(request.route.clone(), "event slot route")?)?;
    let absolute = time(required(request.absolute_deadline, "event slot deadline")?)?;
    let query = Query {
        actor: request.coordinator_id.clone(),
        incarnation: request.incarnation.clone(),
        fingerprint: request
            .seal_sha256
            .as_slice()
            .try_into()
            .map_err(|_| invalid("event seal"))?,
        template_sha256: request
            .template_sha256
            .as_slice()
            .try_into()
            .map_err(|_| invalid("event fragment"))?,
    };
    if query.actor.is_empty()
        || query.incarnation.is_empty()
        || query.actor.len() > 1024
        || query.incarnation.len() > 1024
        || query.fingerprint == [0; 32]
        || query.template_sha256 == [0; 32]
        || target.scope_id != meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
    {
        return Err(invalid("invalid event slot selection"));
    }
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_realtime_event_slot(target, query, certificate, d, service.clock.clone())
            .await?;
        let (phase, version_id) = match v.value.phase {
            Phase::Reserved => (P::Reserved, None),
            Phase::Started => (P::Started, None),
            Phase::Acknowledged(x) => (P::Acknowledged, Some(x.version_id)),
            Phase::Verified(x) | Phase::Publishing(x, _) | Phase::Published(x, _) =>
                (P::Verified, Some(x.version_id)),
        };
        let observation = wire::RealtimeEventSlotObservation {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            reservation: v.value.reservation.to_vec(),
            phase: phase as i32,
            version_id,
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(observation))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadRealtimeEventSlotResponse {
        result: Some(result),
    }))
}
