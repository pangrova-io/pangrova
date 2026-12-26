//! A normal role/grant observation and an explicit archive selection share
//! one authenticated ReadIndex. The latter never grants a role by itself.
use super::{
    certificate, failure, floor_attempt, invalid, recovery_attempt, required, route, target, time,
    wire_log, wire_route, wire_scoped_archive, wire_snapshot_target, wire_snapshot_version,
    wire_time, RootRecoveryService,
};
use meta_protocol::rpc::{
    self as wire,
    read_root_snapshot_slot_request::{ExpectedPending, Slot},
    read_root_snapshot_slot_response::Result as Reply,
    root_snapshot_slot_observation::Slot as Output,
};
use meta_raft::state_machine::{
    read::deadline::ReadDeadline, ReadFailure, RootSnapshotPendingAttempt as Attempt,
    RootSnapshotSlot, RootSnapshotSlotObservation,
};
use tonic::{Request, Response, Status};

fn selection(requested: Option<bool>, slot: &Slot) -> Result<bool, Status> {
    match (requested, slot) {
        (None, _) => Ok(false),
        (Some(true), Slot::Role(_)) => Ok(true),
        _ => Err(invalid("archive selection requires an explicit role read")),
    }
}

fn observation(value: RootSnapshotSlotObservation, requested: bool) -> Result<Reply, ReadFailure> {
    let slot = match value.slot {
        RootSnapshotSlot::Role => Output::Role(wire::RootSnapshotRoleSlot {}),
        RootSnapshotSlot::Grant(placement) => Output::Grant(wire_snapshot_target(placement)),
    };
    let (scoped_archive, policy_record_sha256) = match (requested, value.scoped_archive) {
        (false, None) => (None, None),
        (true, Some(selected)) if matches!(slot, Output::Role(_)) => (
            Some(wire_scoped_archive(selected.witness)),
            Some(selected.policy_record_sha256.to_vec()),
        ),
        _ => return Err(ReadFailure::Unavailable),
    };
    Ok(Reply::Observation(wire::RootSnapshotSlotObservation {
        route: Some(wire_route(value.route)),
        applied: Some(wire_log(value.applied)),
        observed_at: Some(wire_time(value.observed)),
        slot: Some(slot),
        current: value.current.map(wire_snapshot_version),
        pending: value.pending.map(wire_snapshot_version),
        ordinary_scoped: value.ordinary_scoped.map(wire_snapshot_version),
        scoped_archive,
        policy_record_sha256,
    }))
}

pub(super) async fn read(
    service: &RootRecoveryService,
    request: Request<wire::ReadRootSnapshotSlotRequest>,
) -> Result<Response<wire::ReadRootSnapshotSlotResponse>, Status> {
    let caller = certificate(&request)?;
    let value = request.into_inner();
    let root_route = route(required(value.root_route, "root route")?)?;
    let target_route = route(required(value.target_route, "target scope route")?)?;
    let absolute = time(required(
        value.absolute_deadline,
        "snapshot slot read deadline",
    )?)?;
    let attempt = match value.expected_pending {
        None => None,
        Some(ExpectedPending::ExpectedAttempt(v)) => Some(Attempt::Scope(recovery_attempt(v)?)),
        Some(ExpectedPending::ExpectedFloorAdvance(v)) => Some(Attempt::Floor(floor_attempt(v)?)),
    };
    let input = required(value.slot, "exact snapshot slot")?;
    let requested = selection(value.include_archive_selection, &input)?;
    let slot = match input {
        Slot::Role(_) => RootSnapshotSlot::Role,
        Slot::Grant(p) => RootSnapshotSlot::Grant(target(p)?),
    };
    let result = async {
        let _permit = service
            .admission
            .try_acquire()
            .map_err(|_| ReadFailure::Unavailable)?;
        let deadline = ReadDeadline::for_request(service.clock.as_ref(), absolute)?;
        let selected = service
            .root
            .read_root_snapshot_slot(
                root_route,
                target_route,
                slot,
                attempt,
                requested,
                caller,
                deadline,
                service.clock.clone(),
            )
            .await?;
        observation(selected, requested)
    }
    .await
    .unwrap_or_else(|e| Reply::Unavailable(failure(e)));
    Ok(Response::new(wire::ReadRootSnapshotSlotResponse {
        result: Some(result),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_reads_preserve_absence_and_only_role_reads_can_opt_in() {
        let role = Slot::Role(wire::RootSnapshotRoleSlot {});
        let grant = Slot::Grant(wire::RootSnapshotTarget::default());
        for slot in [&role, &grant] {
            assert!(!selection(None, slot).unwrap());
            assert_eq!(
                selection(Some(false), slot).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
        assert!(selection(Some(true), &role).unwrap());
        assert_eq!(
            selection(Some(true), &grant).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}
