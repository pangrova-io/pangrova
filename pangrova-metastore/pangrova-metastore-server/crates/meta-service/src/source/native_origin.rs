// SPDX-License-Identifier: Apache-2.0
//! Independent native observer read. No arbitrary URI, credential or original
//! bytes are accepted in a request or returned by the Meta service.
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_route, wire_time};
use meta_protocol::{managed::origin::observation::ObservationQuery, rpc as wire};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};
pub(super) async fn read(
    s: &SourceAuthorityService,
    certificate: [u8; 32],
    w: wire::ReadNativeOriginObservationRequest,
) -> Result<Response<wire::ReadNativeOriginObservationResponse>, Status> {
    use wire::read_native_origin_observation_response::Result as Output;
    let target = route(required(w.route, "source route")?)?;
    let deadline = time(required(w.absolute_deadline, "observer deadline")?)?;
    let reservation: [u8; 32] = w
        .reserved_observation_sha256
        .try_into()
        .map_err(|_| invalid("reserved original observation"))?;
    if reservation == [0; 32] || w.reservation_revision == 0 || w.physical_witness_revision.is_some_and(|r|r<=w.reservation_revision) {
        return Err(invalid("full original reservation and revision"));
    }
    let revision = w.reservation_revision;
    let outcome = async {
        let d = ReadDeadline::for_request(s.clock.as_ref(), deadline)?;
        let v = s
            .root
            .read_native_origin_observation(
                target,
                ObservationQuery {
                    reservation,
                    revision,
                    physical_witness_revision:w.physical_witness_revision,
                },
                certificate,
                d,
                s.clock.clone(),
            )
            .await?;
        Ok::<_, ReadFailure>(Output::Observation(wire::NativeOriginObservation {
            route: Some(wire_route(v.route)),
            applied: Some(crate::codec::wire_log(v.applied)),
            observed_at: Some(wire_time(v.observed)),
            valid_through: Some(wire_time(v.value.valid_through.min(deadline))),
            reserved_observation_sha256: reservation.to_vec(),
            reservation_revision: revision,
            canonical_initial_qualification: v.value.exact,
        }))
    }
    .await;
    Ok(Response::new(wire::ReadNativeOriginObservationResponse {
        result: Some(outcome.unwrap_or_else(|e| Output::Unavailable(failure(e)))),
    }))
}
