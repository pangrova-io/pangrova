// SPDX-License-Identifier: Apache-2.0
//! Commit-time endpoint selection. A prior registry or telemetry read is never
//! evidence of the exact registration, lease or enrollment at dispatch.
use super::*;
use meta_capability::original_v2::pangrova::protocol::v2::WorkerExecutionIdentity;
use meta_protocol::{
    source::task::frames::worker_execution_sha256,
    task::window::{TaskWindowAction, TaskWindowCommand, TaskWindowIntent, TaskWindowRejection},
    worker::{WorkerEndpoint, WorkerLifecycle},
};

pub(crate) fn require_window_authority(
    view: &ReadView<'_>,
    g: u64,
    before: PersistedLogId,
    capacity: CommittedCapacity,
    command: &TaskWindowCommand,
    intent: &TaskWindowIntent,
    batch: &mut AtomicBatch,
) -> io::Result<Result<(), TaskWindowRejection>> {
    let target = match &intent.action {
        TaskWindowAction::Dispatch {
            worker: Some(target),
            worker_incarnation_sha256,
            ..
        } => Some((target, *worker_incarnation_sha256)),
        _ => None,
    };
    // Only new effects need a current term. The exact original completion or
    // cancellation remains necessary for draining after the lease has expired.
    let group = match &intent.action {
        TaskWindowAction::Open { .. }
        | TaskWindowAction::Reserve { .. }
        | TaskWindowAction::Dispatch { .. } => {
            meta_protocol::source::compaction::PageId::from_window(&intent.identity).map_err(err)?
        }
        _ => None,
    };
    if target.is_none() && group.is_none() {
        return Ok(Ok(()));
    }
    let raw = view
        .read(Family::HardState, state::APPLIED_MEMBERSHIP_KEY)
        .map_err(err)?
        .ok_or_else(|| err("missing applied membership for dispatch"))?;
    let membership = PersistedStoredMembership::decode(&raw, capacity.membership).map_err(err)?;
    let mut selected = Selected::at_prior_committed(view, g, before, membership, capacity);
    let allowed = if let Some((id, ordinal)) = group {
        selected
            .leadership(&command.route, id.term(), id.epoch, command.observed_at)?
            .is_some_and(|proof| {
                proof.holder == intent.owner && proof.valid_through > command.observed_at
            })
            && selected.compaction_dispatch(
                &id,
                ordinal,
                intent,
                &command.route,
                command.observed_at,
            )?
    } else {
        true
    };
    let allowed = allowed
        && match target {
            Some((worker, participant)) => {
                selected.ready_target(&command.route, command.observed_at, worker, participant)?
            }
            None => true,
        };
    if selected.exhausted {
        return Ok(Err(TaskWindowRejection::Capacity));
    }
    if !allowed {
        return Ok(Err(TaskWindowRejection::PermissionDenied));
    }
    // The anchor selector also selects Root in this batch.
    for ((family, key), value) in &selected.raw {
        batch
            .compare_shared(*family, key, value.as_deref())
            .map_err(err)?;
    }
    Ok(Ok(()))
}

impl Selected<'_, '_> {
    pub(in crate::source) fn ready_target(
        &mut self,
        execution: &MetaScopeRoute,
        now: InstantValue,
        endpoint: &WorkerEndpoint,
        participant: [u8; 32],
    ) -> io::Result<bool> {
        let Some((root, _)) = self.active_route(ROOT_DIRECTORY_SCOPE)? else {
            return Ok(false);
        };
        let Some((registry, _)) = self.active_route(WORKER_REGISTRY_SCOPE)? else {
            return Ok(false);
        };
        if [&root, &registry].iter().any(|route| {
            route.group_id != execution.group_id
                || route.cluster_incarnation != execution.cluster_incarnation
        }) || !self.current_scope_clock(ROOT_DIRECTORY_SCOPE, now)?
        {
            return Ok(false);
        }
        let Some(member) = self.registered_worker_by_id(&endpoint.worker_id, now)? else {
            return Ok(false);
        };
        let identity = &member.fence.identity;
        if member.lifecycle != WorkerLifecycle::Ready
            || member.expires_at <= now
            || !endpoint.matches(&member.registration)
            || participant
                != worker_execution_sha256(&WorkerExecutionIdentity {
                    admission_domain_id: identity.admission_domain_id.clone(),
                    incarnation_id: identity.incarnation_id.clone(),
                })
        {
            return Ok(false);
        }
        let Some(raw) = self
            .get(RootActorProcess::worker_identity_key(self.generation, identity).map_err(err)?)?
        else {
            return Ok(false);
        };
        let (process_rev, process) = RootActorProcess::decode(&raw).map_err(err)?;
        prior(process_rev, self.previous)?;
        let cert = process.certificate_sha256;
        let Some(raw) =
            self.get(directory::actor_enrollment_key(self.generation, cert).map_err(err)?)?
        else {
            return Ok(false);
        };
        let (rev, actor) = RootActorEnrollment::decode(&raw).map_err(err)?;
        prior(rev, self.previous)?;
        Ok(rev == process_rev
            && rev <= member.registration_revision
            && actor.permits_worker_self_read(&root, &registry, cert, &identity.worker_id)
            && actor.worker_identity().map_err(err)? == *identity
            && actor.qualified_worker_pool_id == member.qualified_worker_pool_id
            && RootActorProcess::for_actor(&actor).map_err(err)? == process)
    }
}
