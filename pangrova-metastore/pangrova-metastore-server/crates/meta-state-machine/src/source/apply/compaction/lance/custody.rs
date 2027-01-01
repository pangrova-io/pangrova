// SPDX-License-Identifier: Apache-2.0
//! An issued role may never be inferred to be drained from settled rewrite
//! pages. Live decisions and snapshot recovery use the same original slot.
use super::*;
use meta_protocol::source::maintenance::Run;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Physical {
    NotIssued,
    Running,
    Exited(Hash),
    Unresolved,
}

struct Cut<'a> {
    id: &'a PageId,
    owner: &'a str,
    process: &'a str,
    fence: i64,
    generation: u64,
    through: u64,
}

impl Cut<'_> {
    fn inspect(
        &self,
        role: u8,
        grant: Option<&Assignment>,
        mut read: impl FnMut(Vec<u8>) -> io::Result<Option<Vec<u8>>>,
    ) -> io::Result<Physical> {
        let identity = self.id.finalization_window(role).map_err(err)?;
        let root = read(task_window_root_key(self.generation, &identity).map_err(err)?)?;
        let slot = read(task_window_slot_key(self.generation, &identity, 0).map_err(err)?)?;
        let Some(raw) = root else {
            return Ok(if slot.is_none() {
                Physical::NotIssued
            } else {
                Physical::Unresolved
            });
        };
        let Some(grant) = grant else {
            return Ok(Physical::Unresolved);
        };
        let (at, root) = TaskWindowRoot::decode(&raw).map_err(err)?;
        prior(at, self.through)?;
        if root.identity != identity
            || root.roster.expected_slots != 1
            || root.quota.slot_count != 1
            || root.quota.reserved_credits != 1
            || root.roster.plan_roster_sha256 != grant.seal_sha256
            || root.roster.manifest.content_sha256 != grant.seal_sha256
            || root.roster.participant_set_sha256 != grant.worker_incarnation_sha256
            || root.owner_fence.owner_id != self.owner
            || root.owner_fence.owner_incarnation != self.process
            || root.owner_fence.fencing_token != self.fence
            || root.expiry != grant.deadline
        {
            return Ok(Physical::Unresolved);
        }
        let Some(raw) = slot else {
            // An open root still holds quota and its dispatch can still be attempted.
            return Ok(
                if root.state == TaskWindowState::Cancelled
                    && root.released
                    && root.validate_with_slots(&[]).is_ok()
                {
                    Physical::NotIssued
                } else {
                    Physical::Unresolved
                },
            );
        };
        let (at, slot) = TaskWindowSlot::decode(&raw).map_err(err)?;
        prior(at, self.through)?;
        if root
            .validate_with_slots(std::slice::from_ref(&slot))
            .is_err()
            || slot.identity != identity
            || slot.slot_index != 0
            || slot.task_id != grant.task_id
            || slot.sink != TaskWindowSinkContract::ExternalWrites
        {
            return Ok(Physical::Unresolved);
        }
        let [attempt] = slot.attempts.as_slice() else {
            return Ok(Physical::Unresolved);
        };
        let closed = root.state == TaskWindowState::Cancelled
            && root.released
            && root.credits_used == 0
            && attempt.state == TaskWindowAttemptState::Cancelled
            && attempt.credit_released;
        let Some(dispatch) = attempt.dispatch.as_ref() else {
            return Ok(if closed {
                Physical::NotIssued
            } else {
                Physical::Unresolved
            });
        };
        if dispatch.task_id != grant.task_id
            || dispatch.plan_roster_sha256 != grant.seal_sha256
            || dispatch.worker_incarnation_sha256 != grant.worker_incarnation_sha256
            || !dispatch
                .worker
                .as_ref()
                .is_some_and(|w| w.worker_id == grant.worker_id)
            || dispatch.request_checksum == [0; 32]
            || attempt.attempt_number != 1
            || attempt.attempt_id == [0; 16]
        {
            return Ok(Physical::Unresolved);
        }
        if closed {
            if let Some(t) = attempt.terminal.as_ref() {
                if t.drain_state == TaskWindowDrainState::Drained && t.report_sha256 != [0; 32] {
                    return Ok(Physical::Exited(t.report_sha256));
                }
            }
        } else if root.state == TaskWindowState::Open
            && !root.released
            && attempt.state == TaskWindowAttemptState::Dispatched
            && !attempt.credit_released
            && attempt.terminal.is_none()
        {
            return Ok(Physical::Running);
        }
        Ok(Physical::Unresolved)
    }
}

pub(super) fn validate_window(
    s: &mut Selected<'_, '_>,
    id: &PageId,
    owner: &DdlExecutionOwner,
    role: u8,
    report: Option<Hash>,
) -> Result<(), PlanError> {
    let grant = active(s, id, role)?.ok_or_else(conflict)?;
    let cut = Cut {
        id,
        owner: &owner.owner_id,
        process: &owner.owner_incarnation,
        fence: owner.fence,
        generation: s.generation,
        through: s.previous,
    };
    let state = cut.inspect(role, Some(&grant), |key| s.get(key))?;
    if s.exhausted || state != report.map_or(Physical::Running, Physical::Exited) {
        return Err(conflict());
    }
    Ok(())
}

fn released(state: Physical, joined: Option<Hash>, required: bool) -> bool {
    match (state, joined) {
        (Physical::Exited(proof), Some(original)) => proof == original,
        (Physical::Exited(_) | Physical::NotIssued, None) => !required,
        _ => false,
    }
}

pub(in crate::source) fn safe_to_finish(
    (generation, through): (u64, u64),
    run: &Run,
    root: &Ledger,
    role: u8,
    issue: Option<&Issue>,
    success: bool,
    read: impl FnMut(Vec<u8>) -> io::Result<Option<Vec<u8>>>,
) -> io::Result<bool> {
    let id = &root.id;
    let cut = Cut {
        id,
        owner: run.detail("compaction_owner_id"),
        process: run.detail("compaction_owner_incarnation"),
        fence: run.fence(),
        generation,
        through,
    };
    let grant = issue.map(|v| assignment(id, role, v));
    let observed = cut.inspect(role, grant.as_ref(), read)?;
    // Any final slot was reserved only after a dispatched producer. Its
    // missing window cannot be interpreted as a failure before dispatch.
    if role == 1 && !root.slots.is_empty() && observed == Physical::NotIssued {
        return Ok(false);
    }
    Ok(released(
        observed,
        issue.and_then(|i| i.joined.as_ref().map(|j| j.report)),
        success,
    ))
}

pub(in crate::source::apply) fn failure_permitted(
    s: &mut Selected<'_, '_>,
    run: &Run,
    root: &Ledger,
) -> io::Result<bool> {
    let id = &root.id;
    for role in [1, 2] {
        let issue = match (role, record(s, id, role)?) {
            (1, Some(Value::Producer(v))) | (2, Some(Value::Observer(v))) => Some(v),
            (_, None) => None,
            _ => return Ok(false),
        };
        if !safe_to_finish(
            (s.generation, s.previous),
            run,
            root,
            role,
            issue.as_deref(),
            false,
            |k| s.get(k),
        )? || s.exhausted
        {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn failed_run_does_not_release_unresolved_or_foreign_finalization() {
        let proof = [8; 32];
        for state in [Physical::Running, Physical::Unresolved] {
            assert!(!released(state, None, false));
            assert!(!released(state, Some(proof), false));
        }
        assert!(released(Physical::NotIssued, None, false));
        assert!(!released(Physical::NotIssued, Some(proof), false));
        assert!(released(Physical::Exited(proof), None, false));
        assert!(!released(Physical::Exited(proof), Some([9; 32]), false));
        assert!(!released(Physical::NotIssued, None, true));
        assert!(!released(Physical::Exited(proof), None, true));
        assert!(released(Physical::Exited(proof), Some(proof), true));
    }
}
