//! One checked point read for self enrollment and authorized endpoint lookup.
//! A registration returned for a CAS alone does not establish liveness.
use super::{err, Inner, SelectedCoordinator};
use meta_protocol::{
    command::MetaScopeRoute,
    coordinator::{
        self, CoordinatorCredentialIndex, CoordinatorFence, CoordinatorLifecycle,
        CoordinatorMembershipCell, RetiredCoordinatorIdentity, COORDINATOR_REGISTRY_SCOPE,
    },
    state,
    storage::PersistedLogId,
};
use meta_storage::{Family, ReadView};
use std::io;

impl SelectedCoordinator {
    pub(super) fn member_fence(
        &self,
        inner: &Inner,
        view: &ReadView<'_>,
        generation: u64,
        applied: PersistedLogId,
        route: &MetaScopeRoute,
    ) -> io::Result<Option<CoordinatorFence>> {
        let id = &self.identity.coordinator_id;
        let Some(cell) = member_cell(inner, view, generation, applied, route, id)? else {
            let auxiliary = |key: Vec<u8>| view.read(Family::Auxiliary, &key).map_err(err);
            // A registration leaves the primary in place even after retirement.
            if auxiliary(coordinator::credential_key(generation, self.certificate).map_err(err)?)?
                .is_some()
                || auxiliary(coordinator::retired_key(generation, &self.identity).map_err(err)?)?
                    .is_some()
            {
                return inner.corrupt("Coordinator identity without its logical member");
            }
            return Ok(None);
        };
        let same_process = cell.member.fence.identity == self.identity;
        if same_process != (cell.enrollment.certificate_sha256 == self.certificate)
            || same_process && cell.enrollment.enrollment_revision != self.enrollment_revision
        {
            return inner.corrupt("Coordinator member differs from its enrollment");
        }
        Ok(Some(cell.member.fence))
    }
}

pub(super) fn member_cell(
    inner: &Inner,
    view: &ReadView<'_>,
    generation: u64,
    applied: PersistedLogId,
    route: &MetaScopeRoute,
    id: &str,
) -> io::Result<Option<CoordinatorMembershipCell>> {
    let key = coordinator::member_key(generation, id).map_err(err)?;
    let auxiliary = |key: Vec<u8>| view.read(Family::Auxiliary, &key).map_err(err);
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return Ok(None);
    };
    let corrupt = |e| {
        inner.db.quarantine();
        err(e)
    };
    let (revision, cell) = CoordinatorMembershipCell::decode(&raw).map_err(corrupt)?;
    let member = &cell.member;
    let cert = cell.enrollment.certificate_sha256;
    if revision > applied.index
        || member.fence.identity.coordinator_id != id
        || cell.enrollment.enrollment_revision > revision
        || cell
            .enrollment
            .require_current_credential(route, cert)
            .is_err()
    {
        return inner.corrupt("Coordinator member differs from its enrollment or route");
    }

    let key = state::clock_key(generation, COORDINATOR_REGISTRY_SCOPE).map_err(err)?;
    let Some(raw) = view.read(Family::State, &key).map_err(err)? else {
        return inner.corrupt("Coordinator member missing registry clock");
    };
    let (revision, floor) = state::decode_clock(&raw).map_err(corrupt)?;
    if revision > applied.index || cell.require_clock_floor(floor).is_err() {
        return inner.corrupt("Coordinator member exceeds selected clock floor");
    }

    let Some(raw) = auxiliary(coordinator::credential_key(generation, cert).map_err(err)?)? else {
        return inner.corrupt("Coordinator member missing credential");
    };
    let (revision, credential) = CoordinatorCredentialIndex::decode(&raw).map_err(corrupt)?;
    let retired = member.lifecycle == CoordinatorLifecycle::Retired;
    if revision > applied.index
        || credential.certificate_sha256 != cert
        || credential.fence != member.fence
        || credential.retired != retired
    {
        return inner.corrupt("Coordinator member credential mismatch");
    }
    let key = coordinator::retired_key(generation, &member.fence.identity).map_err(err)?;
    match (retired, auxiliary(key)?) {
        (false, None) => (),
        (true, Some(raw)) => {
            let tombstone = RetiredCoordinatorIdentity::decode(&raw).map_err(corrupt)?;
            if tombstone.retired_revision > applied.index
                || tombstone.certificate_sha256 != cert
                || tombstone.fence != member.fence
            {
                return inner.corrupt("Coordinator member tombstone mismatch");
            }
        }
        _ => return inner.corrupt("Coordinator member retirement state mismatch"),
    }
    Ok(Some(cell))
}
