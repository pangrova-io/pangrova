// SPDX-License-Identifier: Apache-2.0
//! Observer inventory and administrator renewal use disjoint selectors and projections.
use super::{codec::failure, SourceAuthorityService};
use crate::codec::{invalid, required, route, time, wire_route, wire_time};
use meta_protocol::{managed::origin::observation::ObservationQuery, rpc as wire};
use meta_raft::replica::{ReadDeadline, ReadFailure};
use tonic::{Response, Status};

enum Selection {
    Observer(ObservationQuery),
    Renewal([u8; 32]),
}

fn select(request: &wire::ReadNativeOriginObservationRequest) -> Result<Selection, Status> {
    if !request.expected_policy_sha256.is_empty() {
        let policy: [u8; 32] = request.expected_policy_sha256.as_slice().try_into()
            .map_err(|_| invalid("expected installed native policy"))?;
        if policy == [0; 32] || !request.reserved_observation_sha256.is_empty()
            || request.reservation_revision != 0 || request.physical_witness_revision.is_some()
        {
            return Err(invalid("exclusive native policy renewal selector"));
        }
        return Ok(Selection::Renewal(policy));
    }
    let reservation: [u8; 32] = request.reserved_observation_sha256.as_slice().try_into()
        .map_err(|_| invalid("reserved original observation"))?;
    let revision = request.reservation_revision;
    if reservation == [0; 32] || revision == 0
        || request.physical_witness_revision.is_some_and(|r| r <= revision)
    {
        return Err(invalid("full original reservation and revision"));
    }
    Ok(Selection::Observer(ObservationQuery {
        reservation,
        revision,
        physical_witness_revision: request.physical_witness_revision,
    }))
}

pub(super) async fn read(
    s: &SourceAuthorityService,
    certificate: [u8; 32],
    w: wire::ReadNativeOriginObservationRequest,
) -> Result<Response<wire::ReadNativeOriginObservationResponse>, Status> {
    use wire::read_native_origin_observation_response::Result as Output;
    let selection = select(&w)?;
    let target = route(required(w.route, "source route")?)?;
    let deadline = time(required(w.absolute_deadline, "observer deadline")?)?;
    let outcome = async {
        let d = ReadDeadline::for_request(s.clock.as_ref(), deadline)?;
        let row = match selection {
            Selection::Observer(query) => {
                let reservation = query.reservation;
                let revision = query.revision;
                let v = s.root.read_native_origin_observation(
                    target, query, certificate, d, s.clock.clone(),
                ).await?;
                let row = wire::NativeOriginObservation {
                    route: Some(wire_route(v.route)),
                    applied: Some(crate::codec::wire_log(v.applied)),
                    observed_at: Some(wire_time(v.observed)),
                    valid_through: Some(wire_time(v.value.valid_through.min(deadline))),
                    reserved_observation_sha256: reservation.to_vec(),
                    reservation_revision: revision,
                    canonical_initial_qualification: v.value.exact,
                    ..Default::default()
                };
                v.publication.check(s.clock.as_ref())?;
                row
            }
            Selection::Renewal(policy) => {
                let v = s.root.read_native_renewal(
                    target, policy, certificate, d, s.clock.clone(),
                ).await?;
                let row = wire::NativeOriginObservation {
                    route: Some(wire_route(v.route)),
                    applied: Some(crate::codec::wire_log(v.applied)),
                    observed_at: Some(wire_time(v.observed)),
                    valid_through: Some(wire_time(v.expires_at)),
                    expected_policy_sha256: policy.to_vec(),
                    global_custody_sha256: v.value.to_vec(),
                    ..Default::default()
                };
                v.publication.check(s.clock.as_ref())?;
                row
            }
        };
        Ok::<_, ReadFailure>(Output::Observation(row))
    }.await;
    Ok(Response::new(wire::ReadNativeOriginObservationResponse {
        result: Some(outcome.unwrap_or_else(|e| Output::Unavailable(failure(e)))),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renewal_selector_never_falls_back_to_observer() {
        let mut request = wire::ReadNativeOriginObservationRequest {
            expected_policy_sha256: vec![1; 32],
            ..Default::default()
        };
        assert!(matches!(select(&request), Ok(Selection::Renewal(_))));
        request.physical_witness_revision = Some(0);
        assert!(select(&request).is_err());
        request.physical_witness_revision = None;
        request.reservation_revision = 11;
        assert!(select(&request).is_err());
        request.reserved_observation_sha256 = vec![2; 32];
        assert!(select(&request).is_err());
        request.expected_policy_sha256.clear();
        assert!(matches!(select(&request), Ok(Selection::Observer(_))));
        for digest in [vec![0; 32], vec![1; 31], vec![1; 33]] {
            let malformed = wire::ReadNativeOriginObservationRequest {
                expected_policy_sha256: digest,
                ..Default::default()
            };
            assert!(select(&malformed).is_err());
        }
    }
}
