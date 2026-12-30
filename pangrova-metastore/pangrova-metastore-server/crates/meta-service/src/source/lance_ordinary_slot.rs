// SPDX-License-Identifier: Apache-2.0
//! A slot read confirms a prior ordinary file transition. It cannot issue a PUT permit.
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_log, wire_time};
use meta_protocol::{
    rpc as wire,
    source::ordinary::{Phase, Query},
};
use meta_raft::replica::ReadDeadline;
use tonic::{Response, Status};

pub(super) async fn read(
    service: &SourceAuthorityService,
    certificate: [u8; 32],
    request: wire::ReadLanceOrdinarySlotRequest,
) -> Result<Response<wire::ReadLanceOrdinarySlotResponse>, Status> {
    use wire::{
        lance_ordinary_slot_observation::Phase as P, read_lance_ordinary_slot_response::Result as R,
    };
    let target = route(required(request.route.clone(), "ordinary slot route")?)?;
    let absolute = time(required(
        request.absolute_deadline,
        "ordinary slot deadline",
    )?)?;
    let query = Query {
        include_data: request.include_data,
        actor: request.coordinator_id.clone(),
        index: request.allocation_index,
        incarnation: request.incarnation.clone(),
        fingerprint: request
            .seal_sha256
            .as_slice()
            .try_into()
            .map_err(|_| invalid("ordinary seal"))?,
        template_sha256: request
            .template_sha256
            .as_slice()
            .try_into()
            .map_err(|_| invalid("ordinary output"))?,
    };
    if (query.include_data && query.index != 0)
        || query.index > 256
        || query.actor.is_empty()
        || query.incarnation.is_empty()
        || query.actor.len() > 1024
        || query.incarnation.len() > 1024
        || query.fingerprint == [0; 32]
        || query.template_sha256 == [0; 32]
        || target.scope_id != meta_protocol::root::directory::SECURITY_SOURCE_PUBLICATION_SCOPE
    {
        return Err(invalid("invalid ordinary slot selection"));
    }
    let result = async {
        let d = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let v = service
            .root
            .read_lance_ordinary_slot(target, query, certificate, d, service.clock.clone())
            .await?;
        let (phase, version_id) = match v.value.phase {
            Phase::Reserved => (P::Reserved, None),
            Phase::Started => (P::Started, None),
            Phase::Acknowledged(x) => (P::Acknowledged, Some(x.version_id)),
            Phase::Verified(x) => (P::Verified, Some(x.version_id)),
        };
        let observation = wire::LanceOrdinarySlotObservation {
            selection: Some(request),
            applied: Some(wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            observation_expires_at: Some(wire_time(v.expires_at)),
            data: v
                .value
                .data
                .into_iter()
                .map(|value| wire::LanceClosedDataFile {
                    object_key: value.object_key,
                    version_id: value.version_id,
                    size_bytes: value.size_bytes as u64,
                    sha256: value.content_sha256.to_vec(),
                })
                .collect(),
            reservation: v.value.reservation.to_vec(),
            phase: phase as i32,
            version_id,
        };
        v.publication.check(service.clock.as_ref())?;
        Ok(R::Observation(observation))
    }
    .await
    .unwrap_or_else(|e| R::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadLanceOrdinarySlotResponse {
        result: Some(result),
    }))
}
