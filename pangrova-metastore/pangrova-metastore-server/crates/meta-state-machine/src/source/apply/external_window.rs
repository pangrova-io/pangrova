// SPDX-License-Identifier: Apache-2.0
//! Verify the issued, one-participant external-write window at the authorization cut.
use super::*;
use meta_protocol::{
    command::InstantValue,
    root::directory::EXECUTION_OWNER_SCOPE,
    source::task::{
        canonical_attempt,
        frames::{worker_execution_sha256, TaskAdmissionSealRequest},
    },
    task::window::{
        self, TaskWindowAttemptState, TaskWindowRoot, TaskWindowSinkContract, TaskWindowSlot,
        TaskWindowState,
    },
    worker::WorkerLifecycle,
};
use sha2::{Digest, Sha256};

pub(super) fn dispatch(
    selected: &mut Selected<'_, '_>,
    seal: TaskAdmissionSealRequest,
    id: window::TaskWindowIdentity,
    fingerprint: [u8; 32],
    authority: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    window_state(selected, seal, id, fingerprint, authority, now, false)
}

pub(super) fn joined(
    selected: &mut Selected<'_, '_>,
    seal: TaskAdmissionSealRequest,
    id: window::TaskWindowIdentity,
    fingerprint: [u8; 32],
    authority: &MetaScopeRoute,
    now: InstantValue,
) -> io::Result<Option<InstantValue>> {
    window_state(selected, seal, id, fingerprint, authority, now, true)
}

fn window_state(
    selected: &mut Selected<'_, '_>,
    seal: TaskAdmissionSealRequest,
    id: window::TaskWindowIdentity,
    fingerprint: [u8; 32],
    authority: &MetaScopeRoute,
    now: InstantValue,
    joined: bool,
) -> io::Result<Option<InstantValue>> {
    let Some(attempt) = seal.attempt else {
        return Ok(None);
    };
    if id.execution_id != attempt.query_or_job_id {
        return Ok(None);
    }
    let attempt_sha: [u8; 32] = Sha256::digest(canonical_attempt(&attempt)).into();
    let Some(owner) = attempt.execution_owner else {
        return Ok(None);
    };
    let Some(peer) = attempt.worker_execution_identity else {
        return Ok(None);
    };
    let Some((execution, _)) = selected.active_route(EXECUTION_OWNER_SCOPE)? else {
        return Ok(None);
    };
    let Some((workers, _)) = selected.active_route(WORKER_REGISTRY_SCOPE)? else {
        return Ok(None);
    };
    if execution.group_id != authority.group_id
        || workers.group_id != authority.group_id
        || execution.authority_epoch != attempt.control_epoch
    {
        return Ok(None);
    }
    let Some(anchor) = selected.original_execution_anchor(
        &attempt.query_or_job_id,
        &owner.owner_id,
        &owner.owner_incarnation,
        owner.fencing_token as i64,
    )?
    else {
        return Ok(None);
    };

    let g = selected.generation;
    let Some(raw) = selected.get(window::task_window_root_key(g, &id).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let worker_sha = worker_execution_sha256(&peer);
    if root.identity != id
        || root.owner_fence.require_anchor(&anchor).is_err()
        || root.roster.expected_slots != 1
        || root.roster.plan_roster_sha256 != fingerprint
        || root.roster.participant_set_sha256 != worker_sha
        || (!joined && (root.state != TaskWindowState::Open || root.released))
        || (joined && (root.state != TaskWindowState::Complete || !root.released
            || root.credits_used != 0 || root.coverage.bits != 1))
    {
        return Ok(None);
    }
    let Some(raw) = selected.get(window::task_window_slot_key(g, &id, 0).map_err(err)?)? else {
        return Ok(None);
    };
    let (revision, slot) = TaskWindowSlot::decode(&raw).map_err(err)?;
    prior(revision, selected.previous)?;
    let [entry] = slot.attempts.as_slice() else {
        return Ok(None);
    };
    let Some(sent) = &entry.dispatch else {
        return Ok(None);
    };
    let Some(endpoint) = &sent.worker else {
        return Ok(None);
    };
    if slot.identity != id
        || slot.task_id != attempt.task_id
        || slot.slot_index != 0
        || slot.sink != TaskWindowSinkContract::ExternalWrites
        || slot.roster_entry_sha256 != attempt_sha
        || entry.attempt_id != attempt_sha[..16]
        || (!joined && (entry.state != TaskWindowAttemptState::Dispatched || entry.credit_released))
        || sent.worker_incarnation_sha256 != worker_sha
        || sent.task_id != attempt.task_id
        || sent.plan_roster_sha256 != fingerprint
        || !seal
            .canonical_request_checksum
            .is_some_and(|c| c.digest == sent.request_checksum)
    {
        return Ok(None);
    }
    if joined {
        let Some(done) = &entry.terminal else {return Ok(None)};
        if entry.state != TaskWindowAttemptState::Completed || !entry.credit_released
            || done.winning_attempt_number != Some(1) || done.coverage.bits != 1
            || done.outcome != window::TaskWindowOutcome::Finished
            || done.drain_state != window::TaskWindowDrainState::Drained
            || done.output_manifest.is_none() || anchor.retired || anchor.anchor.expires_at <= now {
            return Ok(None);
        }
        return Ok(Some(anchor.anchor.expires_at));
    }
    let Some(member) = selected.registered_worker_by_id(&endpoint.worker_id, now)? else {
        return Ok(None);
    };
    let identity = &member.fence.identity;
    if !endpoint.matches(&member.registration)
        || identity.incarnation_id != peer.incarnation_id
        || identity.admission_domain_id != peer.admission_domain_id
        || member.lifecycle != WorkerLifecycle::Ready
    {
        return Ok(None);
    }
    let deadline = InstantValue {
        epoch_second: (seal.deadline_epoch_ms / 1000) as i64,
        nano: (seal.deadline_epoch_ms % 1000) as u32 * 1_000_000,
    };
    let until = deadline
        .min(root.expiry)
        .min(anchor.anchor.expires_at)
        .min(member.expires_at);
    Ok((until > now).then_some(until))
}
